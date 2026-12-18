package io

import (
	"fmt"
	"runtime"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
)

type ReadOptions struct {
	Delimiter       rune
	HasHeader       bool
	Workers         int
	NullValue       string
	Columns         []string
	Filter          expr.Expr
	ExpectedColumns []string
	BatchSize       int64
	RowGroups       []int
}

type Option func(*ReadOptions)

type CSVOption = Option
type JSONOption = Option
type NDJSONOption = Option
type ParquetOption = Option
type CSVReadOptions = ReadOptions
type ParquetReadOptions = ReadOptions
type NDJSONReadOptions = ReadOptions
type JSONReadOptions = ReadOptions

func defaultReadOptions() *ReadOptions {
	return &ReadOptions{
		Delimiter: ',',
		HasHeader: true,
		Workers:   runtime.NumCPU(),
		BatchSize: 100000,
	}
}

func WithDelimiter(d rune) Option {
	return func(o *ReadOptions) { o.Delimiter = d }
}

func WithNoHeader() Option {
	return func(o *ReadOptions) { o.HasHeader = false }
}

func WithHeader(hasHeader bool) Option {
	return func(o *ReadOptions) { o.HasHeader = hasHeader }
}

func WithWorkers(n int) Option {
	return func(o *ReadOptions) { o.Workers = n }
}

func WithNullValue(v string) Option {
	return func(o *ReadOptions) { o.NullValue = v }
}

func WithColumns(names ...string) Option {
	copied := make([]string, len(names))
	copy(copied, names)
	return func(o *ReadOptions) { o.Columns = copied }
}

func WithFilter(filter expr.Expr) Option {
	return func(o *ReadOptions) { o.Filter = filter }
}

func WithExpectedColumns(names ...string) Option {
	copied := make([]string, len(names))
	copy(copied, names)
	return func(o *ReadOptions) { o.ExpectedColumns = copied }
}

func WithParquetBatchSize(size int64) Option {
	return func(o *ReadOptions) { o.BatchSize = size }
}

func WithParquetWorkers(n int) Option {
	return func(o *ReadOptions) { o.Workers = n }
}

func WithParquetColumns(names ...string) Option {
	return WithColumns(names...)
}

func WithParquetRowGroups(groups ...int) Option {
	copied := make([]int, len(groups))
	copy(copied, groups)
	return func(o *ReadOptions) { o.RowGroups = copied }
}

func WithNDJSONWorkers(n int) Option {
	return WithWorkers(n)
}

func parseReadOptions(opts []Option) (*ReadOptions, error) {
	o := defaultReadOptions()
	for _, fn := range opts {
		if fn == nil {
			continue
		}
		fn(o)
	}
	if o.Workers < 1 {
		o.Workers = 1
	}
	if o.Delimiter == 0 {
		return nil, fmt.Errorf("godas: delimiter cannot be NUL")
	}
	if o.BatchSize < 1 {
		o.BatchSize = 100000
	}
	return o, nil
}

func validateExpectedColumns(actual []string, expected []string) error {
	if len(expected) == 0 {
		return nil
	}
	if len(actual) != len(expected) {
		return fmt.Errorf("godas: header validation failed: expected %d columns %v, got %d columns %v", len(expected), expected, len(actual), actual)
	}
	for i := range expected {
		if actual[i] != expected[i] {
			return fmt.Errorf("godas: header validation failed: expected column %d to be %q, got %q", i, expected[i], actual[i])
		}
	}
	return nil
}

func validateExpectedKeys(actual []string, expected []string) error {
	if len(expected) == 0 {
		return nil
	}
	present := make(map[string]struct{}, len(actual))
	for _, k := range actual {
		present[k] = struct{}{}
	}
	for _, k := range expected {
		if _, ok := present[k]; !ok {
			return fmt.Errorf("godas: expected column %q not found in data", k)
		}
	}
	return nil
}

func applyReadOptions(df *dataframe.DataFrame, opts *ReadOptions) (*dataframe.DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: read produced nil dataframe")
	}
	if opts.Filter != nil {
		filtered, err := df.Filter(opts.Filter)
		if err != nil {
			return nil, err
		}
		df = filtered
	}
	if len(opts.Columns) > 0 {
		selected, err := df.Select(opts.Columns...)
		if err != nil {
			return nil, err
		}
		df = selected
	}
	return df, nil
}
