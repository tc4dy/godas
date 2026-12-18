package io

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/series"
)

func validateHeaders(headers []string) error {
	if len(headers) == 0 {
		return fmt.Errorf("godas: header has no columns")
	}
	seen := make(map[string]struct{}, len(headers))
	for i, h := range headers {
		if h == "" {
			return fmt.Errorf("godas: header column %d has an empty name", i)
		}
		if _, dup := seen[h]; dup {
			return fmt.Errorf("godas: duplicate header column %q", h)
		}
		seen[h] = struct{}{}
	}
	return nil
}

func ReadCSV(path string, opts ...Option) (*dataframe.DataFrame, error) {
	options, err := parseReadOptions(opts)
	if err != nil {
		return nil, err
	}
	rc, err := openDecoded(path)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	r := csv.NewReader(bufio.NewReaderSize(rc, 1<<20))
	r.Comma = options.Delimiter
	r.ReuseRecord = false
	records, err := r.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("godas: CSV parse error in %q: %w", path, err)
	}
	if len(records) == 0 {
		empty, _ := dataframe.New()
		return applyReadOptions(empty, options)
	}
	var headers []string
	var dataRows [][]string
	if options.HasHeader {
		headers = make([]string, len(records[0]))
		copy(headers, records[0])
		dataRows = records[1:]
	} else {
		headers = make([]string, len(records[0]))
		for i := range headers {
			headers[i] = fmt.Sprintf("col%d", i)
		}
		dataRows = records
	}
	if err := validateHeaders(headers); err != nil {
		return nil, fmt.Errorf("godas: CSV %q: %w", path, err)
	}
	if err := validateExpectedColumns(headers, options.ExpectedColumns); err != nil {
		return nil, err
	}
	df, err := buildCSVDataFrame(headers, dataRows, options)
	if err != nil {
		return nil, fmt.Errorf("godas: CSV %q: %w", path, err)
	}
	return applyReadOptions(df, options)
}

func buildCSVDataFrame(headers []string, dataRows [][]string, options *ReadOptions) (*dataframe.DataFrame, error) {
	nCols := len(headers)
	nRows := len(dataRows)
	if nCols == 0 {
		return dataframe.New()
	}
	if nRows == 0 {
		cols := make([]*series.Series, nCols)
		for i, h := range headers {
			cols[i] = series.NewString(h, []string{})
		}
		return dataframe.New(cols...)
	}
	raw := make([][]string, nCols)
	for i := range raw {
		raw[i] = make([]string, nRows)
	}
	for ri, row := range dataRows {
		if len(row) != nCols {
			return nil, fmt.Errorf("row %d has %d fields, expected %d", ri+1, len(row), nCols)
		}
		for ci := 0; ci < nCols; ci++ {
			raw[ci][ri] = row[ci]
		}
	}
	cols := make([]*series.Series, nCols)
	workers := options.Workers
	if workers > nCols {
		workers = nCols
	}
	if workers < 1 {
		workers = 1
	}
	if workers == 1 || nCols == 1 {
		for ci := 0; ci < nCols; ci++ {
			cols[ci] = inferAndBuild(headers[ci], raw[ci], options.NullValue)
		}
		return dataframe.New(cols...)
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for ci := range jobs {
				cols[ci] = inferAndBuild(headers[ci], raw[ci], options.NullValue)
			}
		}()
	}
	for ci := 0; ci < nCols; ci++ {
		jobs <- ci
	}
	close(jobs)
	wg.Wait()
	return dataframe.New(cols...)
}

func inferAndBuild(name string, vals []string, nullVal string) *series.Series {
	allInt := true
	allFloat := true
	allBool := true
	allNull := true

	for _, v := range vals {
		if v == nullVal {
			continue
		}
		allNull = false
		if _, err := strconv.ParseInt(v, 10, 64); err != nil {
			allInt = false
		}
		if _, err := strconv.ParseFloat(v, 64); err != nil {
			allFloat = false
		}
		lower := strings.ToLower(v)
		if lower != "true" && lower != "false" {
			allBool = false
		}
	}

	if allNull {
		data := make([]string, len(vals))
		nulls := make([]bool, len(vals))
		for i := range nulls {
			nulls[i] = true
		}
		s := series.NewString(name, data)
		copy(s.Nulls(), nulls)
		return s
	}

	if allInt {
		data := make([]int64, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nullVal {
				nulls[i] = true
				continue
			}
			val, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				nulls[i] = true
				continue
			}
			data[i] = val
		}
		s := series.NewInt64(name, data)
		copy(s.Nulls(), nulls)
		return s
	}

	if allFloat {
		data := make([]float64, len(vals))
		for i, v := range vals {
			if v == nullVal {
				data[i] = math.NaN()
				continue
			}
			val, err := strconv.ParseFloat(v, 64)
			if err != nil {
				data[i] = math.NaN()
				continue
			}
			data[i] = val
		}
		return series.NewFloat64(name, data)
	}

	if allBool {
		data := make([]bool, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nullVal {
				nulls[i] = true
				continue
			}
			lower := strings.ToLower(v)
			if lower == "true" {
				data[i] = true
			} else if lower == "false" {
				data[i] = false
			} else {
				nulls[i] = true
			}
		}
		s := series.NewBool(name, data)
		copy(s.Nulls(), nulls)
		return s
	}

	data := make([]string, len(vals))
	nulls := make([]bool, len(vals))
	for i, v := range vals {
		if v == nullVal {
			nulls[i] = true
			continue
		}
		data[i] = v
	}
	s := series.NewString(name, data)
	copy(s.Nulls(), nulls)
	return s
}

type CSVChunkReader struct {
	path        string
	options     *ReadOptions
	reader      *csv.Reader
	closer      io.ReadCloser
	chunkSize   int
	headers     []string
	initialized bool
	done        bool
	closed      bool
}

func NewCSVChunkReader(path string, chunkSize int, opts ...Option) (*CSVChunkReader, error) {
	options, err := parseReadOptions(opts)
	if err != nil {
		return nil, err
	}
	if chunkSize <= 0 {
		chunkSize = 10000
	}
	rc, err := openDecoded(path)
	if err != nil {
		return nil, err
	}
	r := csv.NewReader(bufio.NewReaderSize(rc, 1<<20))
	r.Comma = options.Delimiter
	r.ReuseRecord = false
	cr := &CSVChunkReader{
		path:      path,
		options:   options,
		reader:    r,
		closer:    rc,
		chunkSize: chunkSize,
	}
	if options.HasHeader {
		rec, err := r.Read()
		if err == io.EOF {
			cr.done = true
			return cr, nil
		}
		if err != nil {
			rc.Close()
			return nil, fmt.Errorf("godas: CSV parse error in %q: %w", path, err)
		}
		headers := make([]string, len(rec))
		copy(headers, rec)
		if err := validateHeaders(headers); err != nil {
			rc.Close()
			return nil, fmt.Errorf("godas: CSV %q: %w", path, err)
		}
		if err := validateExpectedColumns(headers, options.ExpectedColumns); err != nil {
			rc.Close()
			return nil, err
		}
		cr.headers = headers
		cr.initialized = true
	}
	return cr, nil
}

func OpenCSVChunks(path string, chunkSize int, opts ...Option) (*CSVChunkReader, error) {
	return NewCSVChunkReader(path, chunkSize, opts...)
}

func (cr *CSVChunkReader) Headers() []string {
	out := make([]string, len(cr.headers))
	copy(out, cr.headers)
	return out
}

func (cr *CSVChunkReader) Next() (*dataframe.DataFrame, error) {
	if cr.done {
		return nil, io.EOF
	}
	rows := make([][]string, 0, cr.chunkSize)
	for len(rows) < cr.chunkSize {
		rec, err := cr.reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("godas: CSV parse error in %q: %w", cr.path, err)
		}
		if !cr.initialized {
			headers := make([]string, len(rec))
			for i := range headers {
				headers[i] = fmt.Sprintf("col%d", i)
			}
			if err := validateHeaders(headers); err != nil {
				return nil, fmt.Errorf("godas: CSV %q: %w", cr.path, err)
			}
			if err := validateExpectedColumns(headers, cr.options.ExpectedColumns); err != nil {
				return nil, err
			}
			cr.headers = headers
			cr.initialized = true
		}
		copied := make([]string, len(rec))
		copy(copied, rec)
		rows = append(rows, copied)
	}
	if len(rows) == 0 {
		cr.done = true
		return nil, io.EOF
	}
	df, err := buildCSVDataFrame(cr.headers, rows, cr.options)
	if err != nil {
		return nil, fmt.Errorf("godas: CSV %q: %w", cr.path, err)
	}
	df, err = applyReadOptions(df, cr.options)
	if err != nil {
		return nil, err
	}
	return df, nil
}

func (cr *CSVChunkReader) Close() error {
	if cr.closed {
		return nil
	}
	cr.closed = true
	if cr.closer != nil {
		return cr.closer.Close()
	}
	return nil
}

type CSVWriteOptions struct {
	Delimiter rune
}

type CSVWriteOption func(*CSVWriteOptions)

func WithWriteDelimiter(d rune) CSVWriteOption {
	return func(o *CSVWriteOptions) { o.Delimiter = d }
}

func parseWriteOptions(opts []CSVWriteOption) CSVWriteOptions {
	o := CSVWriteOptions{Delimiter: ','}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	if o.Delimiter == 0 {
		o.Delimiter = ','
	}
	return o
}

func WriteCSV(df *dataframe.DataFrame, path string, opts ...CSVWriteOption) error {
	if df == nil {
		return fmt.Errorf("godas: cannot write nil dataframe")
	}
	enc, err := createEncoded(path)
	if err != nil {
		return err
	}
	writeErr := writeCSVTo(df, enc, opts...)
	closeErr := enc.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func WriteCSVTo(df *dataframe.DataFrame, w io.Writer, opts ...CSVWriteOption) error {
	if w == nil {
		return fmt.Errorf("godas: cannot write CSV to nil writer")
	}
	return writeCSVTo(df, w, opts...)
}

func writeCSVTo(df *dataframe.DataFrame, w io.Writer, opts ...CSVWriteOption) error {
	return writeCSVChunkTo(df, w, true, opts...)
}

func WriteCSVChunkTo(df *dataframe.DataFrame, w io.Writer, includeHeader bool, opts ...CSVWriteOption) error {
	if w == nil {
		return fmt.Errorf("godas: cannot write CSV to nil writer")
	}
	return writeCSVChunkTo(df, w, includeHeader, opts...)
}

func writeCSVChunkTo(df *dataframe.DataFrame, w io.Writer, includeHeader bool, opts ...CSVWriteOption) error {
	if df == nil {
		return fmt.Errorf("godas: cannot write nil dataframe")
	}
	options := parseWriteOptions(opts)
	bw := bufio.NewWriterSize(w, 1<<20)
	cw := csv.NewWriter(bw)
	cw.Comma = options.Delimiter
	names := df.ColumnNames()
	if len(names) == 0 {
		return nil
	}
	if includeHeader {
		if err := cw.Write(names); err != nil {
			return fmt.Errorf("godas: CSV write header: %w", err)
		}
	}
	n := df.NRows()
	row := make([]string, len(names))
	for ri := 0; ri < n; ri++ {
		for ci, name := range names {
			row[ci] = df.MustCol(name).StringAt(ri)
		}
		if err := cw.Write(row); err != nil {
			return fmt.Errorf("godas: CSV write row %d: %w", ri, err)
		}
	}
	cw.Flush()
	if err := cw.Error(); err != nil {
		return fmt.Errorf("godas: CSV flush: %w", err)
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("godas: CSV flush: %w", err)
	}
	return nil
}

func ReadTSV(path string, opts ...Option) (*dataframe.DataFrame, error) {
	all := make([]Option, 0, len(opts)+1)
	all = append(all, WithDelimiter('\t'))
	all = append(all, opts...)
	return ReadCSV(path, all...)
}

func WriteTSV(df *dataframe.DataFrame, path string, opts ...CSVWriteOption) error {
	all := make([]CSVWriteOption, 0, len(opts)+1)
	all = append(all, WithWriteDelimiter('\t'))
	all = append(all, opts...)
	return WriteCSV(df, path, all...)
}

func ReadPSV(path string, opts ...Option) (*dataframe.DataFrame, error) {
	all := make([]Option, 0, len(opts)+1)
	all = append(all, WithDelimiter('|'))
	all = append(all, opts...)
	return ReadCSV(path, all...)
}

func WritePSV(df *dataframe.DataFrame, path string, opts ...CSVWriteOption) error {
	all := make([]CSVWriteOption, 0, len(opts)+1)
	all = append(all, WithWriteDelimiter('|'))
	all = append(all, opts...)
	return WriteCSV(df, path, all...)
}
