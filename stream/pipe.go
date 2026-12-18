package stream

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"os"
	"path/filepath"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/io"
)

func newGzipWriter(f *os.File) (*gzip.Writer, error) {
	return gzip.NewWriterLevel(f, gzip.BestSpeed)
}

func writeCSVChunk(df *dataframe.DataFrame, w *bufio.Writer, includeHeader bool, opts ...io.CSVWriteOption) error {
	return io.WriteCSVChunkTo(df, w, includeHeader, opts...)
}

func mapDataFrameRows(df *dataframe.DataFrame, fn func(map[string]any) (map[string]any, error)) (*dataframe.DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas stream: nil dataframe")
	}
	if fn == nil {
		return df, nil
	}
	out := make([]map[string]any, df.NRows())
	for i := 0; i < df.NRows(); i++ {
		rec := make(map[string]any, df.NCols())
		for _, name := range df.ColumnNames() {
			rec[name] = df.MustCol(name).ValueAt(i)
		}
		mapped, err := fn(rec)
		if err != nil {
			return nil, err
		}
		out[i] = mapped
	}
	return recordsToDataFrame(out)
}

func recordsToDataFrame(records []map[string]any) (*dataframe.DataFrame, error) {
	return io.DataFrameFromRecords(records)
}

func (s *Stream) ToCSV(path string, opts ...io.CSVWriteOption) error {
	if s == nil {
		return fmt.Errorf("godas stream: nil stream")
	}
	if filepath.Ext(path) == ".gz" {
		return s.writeCSVGzip(path, opts...)
	}
	var headers []string
	first := true
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("godas stream: create %q: %w", path, err)
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	err = s.ForEach(func(chunk *dataframe.DataFrame) error {
		if first {
			headers = chunk.ColumnNames()
		} else if err := sameColumns(headers, chunk.ColumnNames()); err != nil {
			return err
		}
		err := writeCSVChunk(chunk, bw, first, opts...)
		first = false
		return err
	})
	if err != nil {
		f.Close()
		os.Remove(path)
		return err
	}
	if err := bw.Flush(); err != nil {
		f.Close()
		return fmt.Errorf("godas stream: flush %q: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("godas stream: close %q: %w", path, err)
	}
	return nil
}

func (s *Stream) writeCSVGzip(path string, opts ...io.CSVWriteOption) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	gz, err := newGzipWriter(f)
	if err != nil {
		f.Close()
		return err
	}
	bw := bufio.NewWriterSize(gz, 1<<20)
	var headers []string
	first := true
	writeErr := s.ForEach(func(chunk *dataframe.DataFrame) error {
		if first {
			headers = chunk.ColumnNames()
		} else if err := sameColumns(headers, chunk.ColumnNames()); err != nil {
			return err
		}
		err := writeCSVChunk(chunk, bw, first, opts...)
		first = false
		return err
	})
	flushErr := bw.Flush()
	closeGzErr := gz.Close()
	closeFileErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if flushErr != nil {
		return flushErr
	}
	if closeGzErr != nil {
		return closeGzErr
	}
	return closeFileErr
}

func (s *Stream) ToNDJSON(path string) error {
	if s == nil {
		return fmt.Errorf("godas stream: nil stream")
	}
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("godas stream: create %q: %w", path, err)
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	writeErr := s.ForEach(func(chunk *dataframe.DataFrame) error {
		return io.WriteNDJSONTo(chunk, bw)
	})
	flushErr := bw.Flush()
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}

func (s *Stream) WriteCSV(path string, opts ...io.CSVWriteOption) error {
	return s.ToCSV(path, opts...)
}

func (s *Stream) WriteNDJSON(path string) error {
	return s.ToNDJSON(path)
}

func sameColumns(a, b []string) error {
	if len(a) != len(b) {
		return fmt.Errorf("godas stream: column count changed from %d to %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			return fmt.Errorf("godas stream: column order changed at %d: %q vs %q", i, a[i], b[i])
		}
	}
	return nil
}
