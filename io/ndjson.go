package io

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"

	"github.com/tc4dy/godas/dataframe"
)

func defaultNDJSONReadOptions() NDJSONReadOptions {
	return *defaultReadOptions()
}

func ReadNDJSON(path string, opts ...NDJSONOption) (*dataframe.DataFrame, error) {
	options, err := parseReadOptions(opts)
	if err != nil {
		return nil, err
	}
	rc, err := openDecoded(path)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	scanner := bufio.NewScanner(bufio.NewReaderSize(rc, 1<<20))
	scanner.Buffer(make([]byte, 1024*1024), 64*1024*1024)
	records := make([]map[string]any, 0)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := scanner.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var rec map[string]any
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		if err := dec.Decode(&rec); err != nil {
			return nil, fmt.Errorf("godas: NDJSON parse error in %q at line %d: %w", path, lineNo, err)
		}
		var extra any
		if err := dec.Decode(&extra); err != io.EOF {
			if err == nil {
				return nil, fmt.Errorf("godas: NDJSON parse error in %q at line %d: unexpected trailing value", path, lineNo)
			}
			return nil, fmt.Errorf("godas: NDJSON parse error in %q at line %d: %w", path, lineNo, err)
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("godas: NDJSON scan error in %q: %w", path, err)
	}
	if len(records) == 0 {
		empty, _ := dataframe.New()
		return applyReadOptions(empty, options)
	}
	df, err := buildJSONRecordsDF(records, options.Workers)
	if err != nil {
		return nil, fmt.Errorf("godas: NDJSON %q: %w", path, err)
	}
	if err := validateExpectedKeys(df.ColumnNames(), options.ExpectedColumns); err != nil {
		return nil, err
	}
	return applyReadOptions(df, options)
}

func WriteNDJSON(df *dataframe.DataFrame, path string) error {
	if df == nil {
		return fmt.Errorf("godas: cannot write nil dataframe")
	}
	encWriter, err := createEncoded(path)
	if err != nil {
		return err
	}
	writeErr := writeNDJSONTo(df, encWriter)
	closeErr := encWriter.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func writeNDJSONTo(df *dataframe.DataFrame, w io.Writer) error {
	writer := bufio.NewWriterSize(w, 1<<20)
	enc := json.NewEncoder(writer)
	names := df.ColumnNames()
	n := df.NRows()
	for i := 0; i < n; i++ {
		rec := make(map[string]any, len(names))
		for _, name := range names {
			rec[name] = df.MustCol(name).ValueAt(i)
		}
		if err := enc.Encode(rec); err != nil {
			return fmt.Errorf("godas: NDJSON encode: %w", err)
		}
	}
	if err := writer.Flush(); err != nil {
		return fmt.Errorf("godas: NDJSON flush: %w", err)
	}
	return nil
}

func WriteNDJSONTo(df *dataframe.DataFrame, w io.Writer) error {
	if w == nil {
		return fmt.Errorf("godas: cannot write NDJSON to nil writer")
	}
	return writeNDJSONTo(df, w)
}

func WriteJSONTo(df *dataframe.DataFrame, w io.Writer) error {
	if w == nil {
		return fmt.Errorf("godas: cannot write JSON to nil writer")
	}
	if df == nil {
		return fmt.Errorf("godas: cannot write nil dataframe")
	}
	return writeJSONTo(df, w)
}
