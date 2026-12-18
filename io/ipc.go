package io

import (
	"fmt"
	"io"
	"os"

	"github.com/apache/arrow/go/v14/arrow"
	"github.com/apache/arrow/go/v14/arrow/ipc"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/series"
)

func ReadIPC(path string, opts ...Option) (*dataframe.DataFrame, error) {
	options, err := parseReadOptions(opts)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("godas: cannot open %q: %w", path, err)
	}
	defer f.Close()
	rdr, err := ipc.NewFileReader(f)
	if err != nil {
		return nil, fmt.Errorf("godas: arrow IPC reader error: %w", err)
	}
	defer rdr.Close()
	schema := rdr.Schema()
	nfields := schema.NumFields()
	chunks := make([][]arrow.Array, nfields)
	releaseChunks := func() {
		for _, list := range chunks {
			for _, a := range list {
				if a != nil {
					a.Release()
				}
			}
		}
	}
	defer releaseChunks()
	for {
		rec, err := rdr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("godas: arrow IPC read error: %w", err)
		}
		for i := 0; i < nfields && i < int(rec.NumCols()); i++ {
			col := rec.Column(i)
			if col != nil {
				col.Retain()
				chunks[i] = append(chunks[i], col)
			}
		}
		rec.Release()
	}
	if nfields == 0 {
		empty, _ := dataframe.New()
		return applyReadOptions(empty, options)
	}
	cols := make([]*series.Series, nfields)
	for i := 0; i < nfields; i++ {
		field := schema.Field(i)
		s, err := arrowChunksToSeries(field.Name, chunks[i], field.Type)
		if err != nil {
			return nil, err
		}
		cols[i] = s
	}
	df, err := dataframe.New(cols...)
	if err != nil {
		return nil, err
	}
	if err := validateExpectedKeys(df.ColumnNames(), options.ExpectedColumns); err != nil {
		return nil, err
	}
	return applyReadOptions(df, options)
}

func ReadArrow(path string, opts ...Option) (*dataframe.DataFrame, error) {
	return ReadIPC(path, opts...)
}

func ReadFeather(path string, opts ...Option) (*dataframe.DataFrame, error) {
	return ReadIPC(path, opts...)
}

func WriteIPC(df *dataframe.DataFrame, path string) error {
	if df == nil {
		return fmt.Errorf("godas: cannot write nil dataframe")
	}
	schema, rec, err := dataFrameToArrow(df)
	if err != nil {
		return err
	}
	defer rec.Release()
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("godas: cannot create %q: %w", path, err)
	}
	wr, err := ipc.NewFileWriter(f, ipc.WithSchema(schema))
	if err != nil {
		f.Close()
		return fmt.Errorf("godas: arrow IPC writer error: %w", err)
	}
	writeErr := wr.Write(rec)
	closeErr := wr.Close()
	fileErr := f.Close()
	if writeErr != nil {
		return fmt.Errorf("godas: arrow IPC write error: %w", writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("godas: arrow IPC close error: %w", closeErr)
	}
	if fileErr != nil {
		return fmt.Errorf("godas: arrow IPC file close error: %w", fileErr)
	}
	return nil
}

func WriteArrow(df *dataframe.DataFrame, path string) error {
	return WriteIPC(df, path)
}

func WriteFeather(df *dataframe.DataFrame, path string) error {
	return WriteIPC(df, path)
}
