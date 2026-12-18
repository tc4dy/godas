package io_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/io"
	"github.com/tc4dy/godas/series"
)

func writeTemp(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCSVFormatsAndGzip(t *testing.T) {
	df, _ := dataframe.New(
		series.NewString("name", []string{"a", "b"}),
		series.NewInt64("n", []int64{1, 2}),
	)
	dir := t.TempDir()
	tsv := filepath.Join(dir, "d.tsv")
	if err := io.WriteTSV(df, tsv); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(tsv)
	if err != nil {
		t.Fatal(err)
	}
	if want := "name\tn\na\t1\nb\t2\n"; string(raw) != want {
		t.Fatalf("unexpected tsv %q", string(raw))
	}
	gotTSV, err := io.ReadTSV(tsv)
	if err != nil {
		t.Fatal(err)
	}
	if gotTSV.MustCol("n").RawInts()[1] != 2 {
		t.Fatal("tsv roundtrip failed")
	}
	psv := filepath.Join(dir, "d.psv")
	if err := io.WritePSV(df, psv); err != nil {
		t.Fatal(err)
	}
	gotPSV, err := io.ReadPSV(psv)
	if err != nil {
		t.Fatal(err)
	}
	if gotPSV.NRows() != 2 || gotPSV.MustCol("name").StringAt(0) != "a" {
		t.Fatal("psv roundtrip failed")
	}

	gz := filepath.Join(dir, "d.csv.gz")
	if err := io.WriteCSV(df, gz); err != nil {
		t.Fatal(err)
	}
	gzBytes, err := os.ReadFile(gz)
	if err != nil {
		t.Fatal(err)
	}
	if len(gzBytes) < 2 || gzBytes[0] != 0x1f || gzBytes[1] != 0x8b {
		t.Fatal("expected gzip stream")
	}
	gotGZ, err := io.ReadCSV(gz)
	if err != nil {
		t.Fatal(err)
	}
	if gotGZ.NRows() != 2 {
		t.Fatalf("expected 2 gzip rows, got %d", gotGZ.NRows())
	}
	magic := filepath.Join(dir, "mystery.dat")
	if err := os.WriteFile(magic, gzBytes, 0644); err != nil {
		t.Fatal(err)
	}
	gotMagic, err := io.ReadCSV(magic)
	if err != nil {
		t.Fatal(err)
	}
	if gotMagic.NRows() != 2 {
		t.Fatal("magic gzip detection failed")
	}

	tsvGZ := filepath.Join(dir, "d.tsv.gz")
	if err := io.WriteTSV(df, tsvGZ); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadTSV(tsvGZ); err != nil {
		t.Fatalf("gzip tsv read failed: %v", err)
	}

	jsonGZ := filepath.Join(dir, "d.json.gz")
	if err := io.WriteJSON(df, jsonGZ); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadJSON(jsonGZ); err != nil {
		t.Fatalf("gzip json read failed: %v", err)
	}
	ndGZ := filepath.Join(dir, "d.ndjson.gz")
	if err := io.WriteNDJSON(df, ndGZ); err != nil {
		t.Fatal(err)
	}
	ndOut, err := io.ReadNDJSON(ndGZ)
	if err != nil || ndOut.NRows() != 2 {
		t.Fatalf("gzip ndjson failed: %v", err)
	}
}

func TestCSVOptionsValidation(t *testing.T) {
	path := writeTemp(t, "d.csv", "id,name,score\n1,a,10.5\n2,b,20.5\n3,c,30.5\n")
	filtered, err := io.ReadCSV(path, io.WithColumns("name"), io.WithFilter(expr.Col("id").Gte(int64(2))))
	if err != nil {
		t.Fatal(err)
	}
	if filtered.NCols() != 1 || filtered.NRows() != 2 || filtered.MustCol("name").StringAt(0) != "b" {
		t.Fatalf("unexpected filtered selection %v %d", filtered.ColumnNames(), filtered.NRows())
	}
	if _, err := io.ReadCSV(path, io.WithColumns("id", "nope")); err == nil {
		t.Fatal("expected missing column error")
	}
	checked, err := io.ReadCSV(path, io.WithExpectedColumns("id", "name", "score"))
	if err != nil || checked.NCols() != 3 {
		t.Fatalf("expected columns failed: %v", err)
	}
	if _, err := io.ReadCSV(path, io.WithExpectedColumns("id", "name")); err == nil {
		t.Fatal("expected header length error")
	}
	if _, err := io.ReadCSV(path, io.WithExpectedColumns("id", "wrong", "score")); err == nil {
		t.Fatal("expected header name error")
	}
	if _, err := io.ReadCSV(writeTemp(t, "dup.csv", "a,a\n1,2\n")); err == nil {
		t.Fatal("expected duplicate header error")
	}
	if _, err := io.ReadCSV(writeTemp(t, "emptyh.csv", "a,\n1,2\n")); err == nil {
		t.Fatal("expected empty header error")
	}
	if _, err := io.ReadCSV(writeTemp(t, "ragged.csv", "a,b\n1,2\n3\n")); err == nil {
		t.Fatal("expected ragged row error")
	}
	alt, err := io.ReadCSV(writeTemp(t, "semi.csv", "a;b\n1;x\n"), io.WithDelimiter(';'))
	if err != nil || alt.MustCol("b").StringAt(0) != "x" {
		t.Fatalf("delimiter option failed: %v", err)
	}
	if _, err := io.ReadCSV(path, io.WithDelimiter(0)); err == nil {
		t.Fatal("expected NUL delimiter error")
	}
	nulls, err := io.ReadCSV(writeTemp(t, "null.csv", "x\nNA\n2\n"), io.WithNullValue("NA"))
	if err != nil {
		t.Fatal(err)
	}
	if !nulls.MustCol("x").IsNull(0) || nulls.MustCol("x").RawInts()[1] != 2 || nulls.MustCol("x").DType() != series.Int64 {
		t.Fatal("null token inference failed")
	}
}

func TestJSONInferenceAndOptions(t *testing.T) {
	df, err := io.DataFrameFromRecords([]map[string]any{
		{"i": 1, "f": 1, "s": "a", "b": true, "mixed": 1.5},
		{"i": nil, "f": 2.5, "s": nil, "b": nil, "mixed": 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	if df.MustCol("i").DType() != series.Int64 || !df.MustCol("i").IsNull(1) {
		t.Fatalf("integral column should infer int64 with null, got %s", df.MustCol("i").DType())
	}
	if df.MustCol("f").DType() != series.Float64 || df.MustCol("f").RawFloats()[0] != 1 {
		t.Fatal("float inference failed")
	}
	if df.MustCol("mixed").DType() != series.Float64 {
		t.Fatal("mixed numbers should infer float64")
	}
	if df.MustCol("b").DType() != series.Bool || df.MustCol("b").IsNull(0) {
		t.Fatal("bool inference failed")
	}
	if df.MustCol("s").DType() != series.String || !df.MustCol("s").IsNull(1) {
		t.Fatal("string null inference failed")
	}

	path := writeTemp(t, "d.json", `[{"id":1,"name":"a","score":1.5,"flag":true},{"id":2,"name":"b","score":2.5,"flag":false}]`)
	sel, err := io.ReadJSON(path, io.WithColumns("name"), io.WithFilter(expr.Col("id").Gt(1)), io.WithWorkers(2))
	if err != nil {
		t.Fatal(err)
	}
	if sel.NCols() != 1 || sel.MustCol("name").StringAt(0) != "b" {
		t.Fatalf("unexpected json selection %v", sel.ColumnNames())
	}
	fullJSON, err := io.ReadJSON(path)
	if err != nil {
		t.Fatal(err)
	}
	if fullJSON.MustCol("id").DType() != series.Int64 || fullJSON.MustCol("id").RawInts()[1] != 2 {
		t.Fatalf("expected integral json column as int64, got %s", fullJSON.MustCol("id").DType())
	}
	if fullJSON.MustCol("score").DType() != series.Float64 || fullJSON.MustCol("score").RawFloats()[0] != 1.5 {
		t.Fatalf("expected decimal json column as float64, got %s", fullJSON.MustCol("score").DType())
	}
	if _, err := io.ReadJSON(writeTemp(t, "trailing.json", `[{"a":1}] []`)); err == nil {
		t.Fatal("expected trailing JSON value error")
	}
	if _, err := io.ReadJSON(path, io.WithExpectedColumns("id", "missing")); err == nil {
		t.Fatal("expected JSON expected key error")
	}
	if _, err := io.ReadJSON(path, io.WithExpectedColumns("id", "name")); err != nil {
		t.Fatalf("expected key subset should pass: %v", err)
	}
	if _, err := io.ReadJSON(writeTemp(t, "bad.json", `{oops`)); err == nil {
		t.Fatal("expected JSON parse error")
	}
	if err := io.WriteJSON(nil, filepath.Join(t.TempDir(), "x.json")); err == nil {
		t.Fatal("expected nil write error")
	}
	var buf bytes.Buffer
	if err := io.WriteJSONTo(df, &buf); err != nil || buf.Len() == 0 {
		t.Fatalf("WriteJSONTo failed: %v", err)
	}
	if err := io.WriteJSONTo(df, nil); err == nil {
		t.Fatal("expected nil writer error")
	}
}

func TestNDJSONOptionsAndWrite(t *testing.T) {
	path := writeTemp(t, "d.ndjson", "{\"id\":1,\"v\":\"a\"}\n{\"id\":2,\"v\":\"b\"}\n{\"id\":3,\"v\":\"c\"}\n")
	df, err := io.ReadNDJSON(path, io.WithColumns("id"), io.WithFilter(expr.Col("id").Lt(3)), io.WithNDJSONWorkers(2))
	if err != nil {
		t.Fatal(err)
	}
	if df.NCols() != 1 || df.NRows() != 2 {
		t.Fatalf("unexpected ndjson options result %dx%d", df.NRows(), df.NCols())
	}
	if df.MustCol("id").DType() != series.Int64 || df.MustCol("id").RawInts()[0] != 1 {
		t.Fatalf("expected integral ndjson column as int64, got %s", df.MustCol("id").DType())
	}
	if _, err := io.ReadNDJSON(path, io.WithExpectedColumns("nope")); err == nil {
		t.Fatal("expected ndjson key validation error")
	}
	if _, err := io.ReadNDJSON(writeTemp(t, "bad.ndjson", "{}\n{bad\n")); err == nil {
		t.Fatal("expected ndjson parse error")
	}
	var buf bytes.Buffer
	if err := io.WriteNDJSONTo(df, &buf); err != nil || buf.Len() == 0 {
		t.Fatalf("WriteNDJSONTo failed: %v", err)
	}
	single := writeTemp(t, "one.ndjson", "{\"a\":[1,2]}\n")
	singleDF, err := io.ReadNDJSON(single)
	if err != nil || singleDF.MustCol("a").StringAt(0) != "[1,2]" {
		t.Fatalf("expected array value as string, got %v %v", singleDF, err)
	}
	if _, err := io.ReadNDJSON(writeTemp(t, "top.ndjson", "[1,2]\n")); err == nil {
		t.Fatal("expected non-object NDJSON error")
	}
}

func TestIPCAndFeatherRoundTrip(t *testing.T) {
	ts := []time.Time{
		time.Date(2024, 1, 2, 3, 4, 5, 123000, time.UTC),
		time.Date(2024, 6, 7, 8, 9, 10, 0, time.UTC),
		time.Time{},
	}
	df, err := dataframe.New(
		series.NewInt64("id", []int64{1, 2, 3}),
		series.NewFloat64("x", []float64{1.5, math.NaN(), 3.5}),
		series.NewString("s", []string{"a", "", "c"}),
		series.NewBool("b", []bool{true, false, true}),
		series.NewTime("t", ts),
	)
	if err != nil {
		t.Fatal(err)
	}
	df.MustCol("s").Nulls()[1] = true
	df.MustCol("t").Nulls()[2] = true
	dir := t.TempDir()
	ipc := filepath.Join(dir, "d.arrow")
	if err := io.WriteIPC(df, ipc); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadIPC(ipc)
	if err != nil {
		t.Fatal(err)
	}
	if got.NRows() != 3 || got.NCols() != 5 {
		t.Fatalf("unexpected shape %dx%d", got.NRows(), got.NCols())
	}
	if !got.MustCol("x").IsNull(1) || !got.MustCol("s").IsNull(1) || !got.MustCol("t").IsNull(2) {
		t.Fatalf("nulls lost in IPC roundtrip x=%v s=%v t=%v", got.MustCol("x").Nulls(), got.MustCol("s").Nulls(), got.MustCol("t").Nulls())
	}
	gotT, ok := got.MustCol("t").GetTime(0)
	if !ok || !gotT.Equal(ts[0]) {
		t.Fatalf("timestamp roundtrip mismatch: %v vs %v", gotT, ts[0])
	}
	if got.MustCol("b").DType() != series.Bool || got.MustCol("b").RawBools()[1] {
		t.Fatal("bool roundtrip failed")
	}
	arrowPath := filepath.Join(dir, "d.feather")
	if err := io.WriteArrow(df, arrowPath); err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadFeather(arrowPath, io.WithColumns("id")); err != nil || got.NCols() != 1 || got.NRows() != 3 {
		t.Fatalf("feather selection failed: %v", err)
	}
	if _, err := io.ReadArrow(arrowPath, io.WithExpectedColumns("zzz")); err == nil {
		t.Fatal("expected IPC key validation error")
	}
	if _, err := io.ReadIPC(ipc, io.WithFilter(expr.Col("id").Eq(int64(2)))); err != nil {
		t.Fatal(err)
	}
	if err := io.WriteIPC(nil, ipc); err == nil {
		t.Fatal("expected nil IPC write error")
	}
	if _, err := io.ReadIPC(writeTemp(t, "bad.arrow", "not arrow")); err == nil {
		t.Fatal("expected IPC parse error")
	}
}

func TestParquetOptions(t *testing.T) {
	df, _ := dataframe.New(
		series.NewInt64("id", []int64{1, 2, 3, 4}),
		series.NewString("g", []string{"a", "a", "b", "b"}),
		series.NewFloat64("v", []float64{10, 20, 30, 40}),
	)
	path := filepath.Join(t.TempDir(), "d.parquet")
	if err := io.WriteParquet(df, path); err != nil {
		t.Fatal(err)
	}
	projected, err := io.ReadParquet(path, io.WithParquetColumns("g", "v"), io.WithParquetRowGroups(0), io.WithParquetBatchSize(1024), io.WithParquetWorkers(2))
	if err != nil {
		t.Fatal(err)
	}
	if projected.NCols() != 2 || projected.MustCol("g").StringAt(2) != "b" || projected.MustCol("v").RawFloats()[3] != 40 {
		t.Fatalf("unexpected projected parquet %v", projected.ColumnNames())
	}
	if _, err := io.ReadParquet(path, io.WithParquetColumns("nope")); err == nil {
		t.Fatal("expected missing parquet column error")
	}
	if _, err := io.ReadParquet(path, io.WithParquetColumns("id", "id")); err == nil {
		t.Fatal("expected duplicate parquet column error")
	}
	if _, err := io.ReadParquet(path, io.WithParquetRowGroups(5)); err == nil {
		t.Fatal("expected row group bounds error")
	}
	filtered, err := io.ReadParquet(path, io.WithFilter(expr.Col("v").Gt(20.0)), io.WithColumns("id"))
	if err != nil {
		t.Fatal(err)
	}
	if filtered.NCols() != 1 || filtered.NRows() != 2 || filtered.MustCol("id").RawInts()[0] != 3 {
		t.Fatalf("unexpected filtered parquet %v %d", filtered.ColumnNames(), filtered.NRows())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := io.ReadParquetContext(ctx, path); err == nil {
		t.Fatal("expected cancelled parquet context error")
	}
	if err := io.WriteParquetContext(ctx, df, path); err == nil {
		t.Fatal("expected cancelled write context error")
	}
	var nilDF *dataframe.DataFrame
	if err := io.WriteParquet(nilDF, path); err == nil {
		t.Fatal("expected nil parquet write error")
	}
}

func gzipBytes(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestGzipMagicReadiness(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "blob")
	if err := os.WriteFile(path, gzipBytes(t, "a,b\n1,2\n"), 0644); err != nil {
		t.Fatal(err)
	}
	df, err := io.ReadCSV(path)
	if err != nil || df.NRows() != 1 {
		t.Fatalf("gzip magic CSV failed: %v", err)
	}
}
