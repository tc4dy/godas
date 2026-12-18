package stream_test

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/io"
	"github.com/tc4dy/godas/series"
	"github.com/tc4dy/godas/stream"
)

func makeFrame(t *testing.T, rows int) *dataframe.DataFrame {
	t.Helper()
	ids := make([]int64, rows)
	vals := make([]float64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
		vals[i] = float64(i) * 1.5
		if i == rows-1 && rows > 0 {
			vals[i] = math.NaN()
		}
	}
	df, err := dataframe.New(series.NewInt64("id", ids), series.NewFloat64("value", vals))
	if err != nil {
		t.Fatal(err)
	}
	return df
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestStreamCSVChunkingAndHeaderOnce(t *testing.T) {
	var b strings.Builder
	b.WriteString("id,value\n")
	for i := 0; i < 7; i++ {
		b.WriteString(strings.TrimSpace(strings.Join([]string{string(rune('0' + i)), string(rune('0' + i))}, ",")))
		b.WriteByte('\n')
	}
	path := writeFile(t, "d.csv", b.String())
	var chunks int
	var rows int
	progressCalls := 0
	var last stream.Progress
	var mu sync.Mutex
	err := stream.FromCSV(path).Chunk(3).WithProgress(func(p stream.Progress) {
		mu.Lock()
		defer mu.Unlock()
		progressCalls++
		last = p
	}).Sink(func(df *dataframe.DataFrame) error {
		chunks++
		rows += df.NRows()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if chunks != 3 || rows != 7 {
		t.Fatalf("expected 3 chunks and 7 rows, got %d and %d", chunks, rows)
	}
	if progressCalls != 4 || !last.Done || last.Rows != 7 || last.Chunks != 3 || last.Bytes <= 0 {
		t.Fatalf("unexpected progress %d %+v", progressCalls, last)
	}

	dir := t.TempDir()
	csvOut := filepath.Join(dir, "out.csv")
	if err := stream.FromCSV(path).Chunk(3).ToCSV(csvOut); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(csvOut)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(raw), "id,value") != 1 {
		t.Fatalf("expected single header, got %q", string(raw))
	}
	outDF, err := io.ReadCSV(csvOut)
	if err != nil {
		t.Fatal(err)
	}
	if outDF.NRows() != 7 || outDF.MustCol("id").RawInts()[6] != 6 {
		t.Fatal("csv stream output mismatch")
	}

	gzOut := filepath.Join(dir, "out.csv.gz")
	if err := stream.FromCSV(path).Chunk(2).WriteCSV(gzOut); err != nil {
		t.Fatal(err)
	}
	gzDF, err := io.ReadCSV(gzOut)
	if err != nil || gzDF.NRows() != 7 {
		t.Fatalf("gzip csv output mismatch: %v", err)
	}

	ndOut := filepath.Join(dir, "out.ndjson")
	if err := stream.FromCSV(path).Chunk(4).ToNDJSON(ndOut); err != nil {
		t.Fatal(err)
	}
	ndDF, err := io.ReadNDJSON(ndOut)
	if err != nil || ndDF.NRows() != 7 {
		t.Fatalf("ndjson stream output mismatch: %v", err)
	}
}

func TestStreamTransforms(t *testing.T) {
	path := makeCSVFile(t, 10)
	doubled, err := stream.FromCSV(path).Chunk(4).
		Map(stream.Func(func(df *dataframe.DataFrame) (*dataframe.DataFrame, error) {
			return df.WithExpr("double", expr.Col("value").Mul(int64(2)))
		})).
		Filter(expr.Col("double").Gte(int64(20))).
		Collect()
	if err != nil {
		t.Fatal(err)
	}
	if doubled.NRows() != 9 || !doubled.HasCol("double") {
		t.Fatalf("unexpected transformed rows %d", doubled.NRows())
	}
	flat, err := stream.FromCSV(path).Chunk(4).FlatMap(stream.FlatMap(func(df *dataframe.DataFrame) ([]*dataframe.DataFrame, error) {
		half := df.NRows() / 2
		a, err := df.Slice(0, half)
		if err != nil {
			return nil, err
		}
		b, err := df.Slice(half, df.NRows())
		if err != nil {
			return nil, err
		}
		return []*dataframe.DataFrame{a, b}, nil
	})).Collect()
	if err != nil || flat.NRows() != 10 {
		t.Fatalf("flatmap failed: %v", err)
	}
	mapped, err := stream.FromCSV(path).Chunk(5).
		Map(stream.RowMap(func(rec map[string]any) (map[string]any, error) {
			rec["label"] = "row"
			return rec, nil
		})).
		Collect()
	if err != nil || mapped.NRows() != 10 || mapped.MustCol("label").StringAt(0) != "row" {
		t.Fatalf("row map failed: %v", err)
	}
	helperMapped, err := stream.FromCSV(path).Chunk(5).
		Pipe(stream.Map(func(df *dataframe.DataFrame) (*dataframe.DataFrame, error) {
			return df.Filter(expr.Col("id").Lt(int64(3)))
		})).
		Pipe(stream.Filter(expr.Col("value").Gte(int64(0)))).
		Collect()
	if err != nil || helperMapped.NRows() != 3 {
		t.Fatalf("helper pipe failed: %v", err)
	}
	filtered, err := stream.FromCSV(path).Chunk(5).Filter(expr.Col("id").Gte(int64(8))).Collect()
	if err != nil || filtered.NRows() != 2 {
		t.Fatalf("method filter failed: %v", err)
	}
}

func TestStreamAllSources(t *testing.T) {
	path := makeCSVFile(t, 12)
	df, err := io.ReadCSV(path)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "d.json")
	if err := io.WriteJSON(df, jsonPath); err != nil {
		t.Fatal(err)
	}
	gotJSON, err := stream.FromJSON(jsonPath).Chunk(5).Collect()
	if err != nil || gotJSON.NRows() != 12 {
		t.Fatalf("json source failed: %v", err)
	}
	ndPath := filepath.Join(dir, "d.ndjson")
	if err := io.WriteNDJSON(df, ndPath); err != nil {
		t.Fatal(err)
	}
	gotND, err := stream.FromNDJSON(ndPath).Chunk(4).Workers(3).Collect()
	if err != nil || gotND.NRows() != 12 {
		t.Fatalf("ndjson source failed: %v", err)
	}
	pqPath := filepath.Join(dir, "d.parquet")
	if err := io.WriteParquet(df, pqPath); err != nil {
		t.Fatal(err)
	}
	gotPQ, err := stream.FromParquet(pqPath).Chunk(5).Collect()
	if err != nil || gotPQ.NRows() != 12 {
		t.Fatalf("parquet source failed: %v", err)
	}
	_, err = stream.FromJSON(filepath.Join(dir, "missing.json")).Collect()
	if err == nil {
		t.Fatal("expected missing json error")
	}
	bad := filepath.Join(dir, "bad.ndjson")
	os.WriteFile(bad, []byte("{}\nbroken\n"), 0644)
	if _, err := stream.FromNDJSON(bad).Collect(); err == nil {
		t.Fatal("expected bad ndjson error")
	}
	if _, err := stream.FromParquet(filepath.Join(dir, "bad.parquet")).Collect(); err == nil {
		t.Fatal("expected bad parquet error")
	}
}

func TestStreamMaxMemoryAndErrors(t *testing.T) {
	path := makeCSVFile(t, 100)
	_, err := stream.FromCSV(path).Chunk(10).WithMaxMemory(1).Collect()
	var interrupt *stream.InterruptError
	if !errors.As(err, &interrupt) {
		t.Fatalf("expected InterruptError, got %v", err)
	}
	err = stream.FromCSV(path).Chunk(10).WithMaxMemory(1).ForEach(func(df *dataframe.DataFrame) error { return nil })
	if !errors.As(err, &interrupt) {
		t.Fatalf("expected foreach InterruptError, got %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := stream.FromCSV(path).Chunk(10).CollectContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancel error, got %v", err)
	}
	if err := stream.FromCSV(path).Chunk(10).ForEachContext(ctx, func(df *dataframe.DataFrame) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancel foreach error, got %v", err)
	}
	boom := errors.New("sink boom")
	if err := stream.FromCSV(path).Chunk(10).ForEach(func(df *dataframe.DataFrame) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("expected sink error, got %v", err)
	}
	panicErr := stream.FromCSV(path).Chunk(10).Pipe(func(df *dataframe.DataFrame) (*dataframe.DataFrame, error) {
		panic("pipe exploded")
	}).ForEach(func(df *dataframe.DataFrame) error { return nil })
	if panicErr == nil || !strings.Contains(panicErr.Error(), "panic") {
		t.Fatalf("expected recovered panic error, got %v", panicErr)
	}
	flatPanic := stream.FromCSV(path).Chunk(10).FlatMap(func(df *dataframe.DataFrame) ([]*dataframe.DataFrame, error) {
		panic("flat exploded")
	}).ForEach(func(df *dataframe.DataFrame) error { return nil })
	if flatPanic == nil || !strings.Contains(flatPanic.Error(), "panic") {
		t.Fatalf("expected recovered flatmap panic error, got %v", flatPanic)
	}
	if err := stream.FromCSV(path).Chunk(10).ForEach(nil); err == nil {
		t.Fatal("expected nil callback error")
	}
}

func TestStreamConcurrentWorkers(t *testing.T) {
	path := makeCSVFile(t, 200)
	var seen sync.Map
	var count int
	var mu sync.Mutex
	var last stream.Progress
	err := stream.FromCSV(path).Chunk(17).Workers(4).
		WithProgress(func(p stream.Progress) {
			mu.Lock()
			last = p
			mu.Unlock()
		}).
		Sink(func(df *dataframe.DataFrame) error {
			mu.Lock()
			count += df.NRows()
			mu.Unlock()
			for i := 0; i < df.NRows(); i++ {
				v := df.MustCol("id").RawInts()[i]
				if _, loaded := seen.LoadOrStore(v, true); loaded {
					return errors.New("duplicate row")
				}
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if count != 200 {
		t.Fatalf("expected 200 rows, got %d", count)
	}
	mu.Lock()
	done := last.Done
	rows := last.Rows
	mu.Unlock()
	if !done || rows != 200 {
		t.Fatalf("unexpected concurrent progress done=%v rows=%d", done, rows)
	}
}

func TestStreamColumnMismatchAndNil(t *testing.T) {
	path := makeCSVFile(t, 10)
	dir := t.TempDir()
	mismatch := stream.FromCSV(path).Chunk(5).FlatMap(func(df *dataframe.DataFrame) ([]*dataframe.DataFrame, error) {
		a, err := df.Select("id")
		if err != nil {
			return nil, err
		}
		b, err := df.Select("id", "value")
		if err != nil {
			return nil, err
		}
		return []*dataframe.DataFrame{a, b}, nil
	})
	if err := mismatch.ToCSV(filepath.Join(dir, "bad.csv")); err == nil {
		t.Fatal("expected schema mismatch error")
	}
	if err := mismatch.ToCSV(filepath.Join(dir, "bad.csv.gz")); err == nil {
		t.Fatal("expected gzip schema mismatch error")
	}
	if _, err := os.Stat(filepath.Join(dir, "bad.csv")); !os.IsNotExist(err) {
		t.Fatal("failed csv output should be removed")
	}
	empty := writeFile(t, "empty.csv", "id,value\n")
	emptyDF, err := stream.FromCSV(empty).Collect()
	if err != nil || emptyDF.NRows() != 0 {
		t.Fatalf("expected empty collect, got %v", err)
	}
	var nilStream *stream.Stream
	if err := nilStream.ToCSV(filepath.Join(dir, "x.csv")); err == nil {
		t.Fatal("expected nil stream ToCSV error")
	}
	if err := nilStream.ToNDJSON(filepath.Join(dir, "x.ndjson")); err == nil {
		t.Fatal("expected nil stream ToNDJSON error")
	}
	if _, err := nilStream.Collect(); err == nil {
		t.Fatal("expected nil stream Collect error")
	}
	if err := nilStream.ForEach(func(df *dataframe.DataFrame) error { return nil }); err == nil {
		t.Fatal("expected nil stream ForEach error")
	}
	if err := stream.FromCSV(path).Chunk(5).Pipe(stream.Filter(nil)).Sink(func(df *dataframe.DataFrame) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestStreamCSVOptions(t *testing.T) {
	path := writeFile(t, "opts.csv", "id,name\n1,a\n2,b\n3,c\n4,d\n")
	df, err := stream.FromCSV(path, io.WithColumns("name"), io.WithFilter(expr.Col("id").Gte(int64(2)))).Chunk(2).Collect()
	if err != nil {
		t.Fatal(err)
	}
	if df.NCols() != 1 || df.NRows() != 3 || df.MustCol("name").StringAt(0) != "b" {
		t.Fatalf("unexpected stream csv options %v %d", df.ColumnNames(), df.NRows())
	}
}
