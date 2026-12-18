package io

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/series"
)

func ReadJSON(path string, opts ...Option) (*dataframe.DataFrame, error) {
	options, err := parseReadOptions(opts)
	if err != nil {
		return nil, err
	}
	rc, err := openDecoded(path)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(rc)
	closeErr := rc.Close()
	if readErr != nil {
		return nil, fmt.Errorf("godas: cannot read %q: %w", path, readErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("godas: close %q: %w", path, closeErr)
	}
	var records []map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&records); err != nil {
		return nil, fmt.Errorf("godas: JSON parse error in %q: %w", path, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("godas: JSON parse error in %q: unexpected trailing value", path)
		}
		return nil, fmt.Errorf("godas: JSON parse error in %q: %w", path, err)
	}
	if len(records) == 0 {
		empty, _ := dataframe.New()
		return applyReadOptions(empty, options)
	}
	df, err := buildJSONRecordsDF(records, options.Workers)
	if err != nil {
		return nil, fmt.Errorf("godas: JSON %q: %w", path, err)
	}
	if err := validateExpectedKeys(df.ColumnNames(), options.ExpectedColumns); err != nil {
		return nil, err
	}
	return applyReadOptions(df, options)
}

func DataFrameFromRecords(records []map[string]any, workers ...int) (*dataframe.DataFrame, error) {
	w := runtime.NumCPU()
	if len(workers) > 0 && workers[0] > 0 {
		w = workers[0]
	}
	return buildJSONRecordsDF(records, w)
}

func buildJSONRecordsDF(records []map[string]any, workers int) (*dataframe.DataFrame, error) {
	if len(records) == 0 {
		return dataframe.New()
	}
	keySet := make(map[string]struct{})
	for _, rec := range records {
		for k := range rec {
			keySet[k] = struct{}{}
		}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) == 0 {
		return dataframe.New()
	}
	n := len(records)
	cols := make([]*series.Series, len(keys))
	if workers < 1 {
		workers = 1
	}
	if workers > len(keys) {
		workers = len(keys)
	}
	build := func(ki int) {
		k := keys[ki]
		raw := make([]any, n)
		for i, rec := range records {
			raw[i] = rec[k]
		}
		cols[ki] = inferJSONSeries(k, raw)
	}
	if workers == 1 || len(keys) == 1 {
		for ki := range keys {
			build(ki)
		}
		return dataframe.New(cols...)
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for ki := range jobs {
				build(ki)
			}
		}()
	}
	for ki := range keys {
		jobs <- ki
	}
	close(jobs)
	wg.Wait()
	return dataframe.New(cols...)
}

func inferJSONSeries(name string, vals []any) *series.Series {
	seenInt := false
	seenReal := false
	seenBool := false
	seenString := false
	seenTime := false
	seenOther := false
	for _, v := range vals {
		if v == nil {
			continue
		}
		switch x := v.(type) {
		case json.Number:
			if _, err := x.Int64(); err == nil {
				seenInt = true
			} else {
				seenReal = true
			}
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			seenInt = true
		case float64, float32:
			seenReal = true
		case bool:
			seenBool = true
		case string:
			seenString = true
		case time.Time:
			seenTime = true
		default:
			seenOther = true
		}
	}
	seenFloat := seenInt || seenReal
	onlyFloat := seenFloat && !seenBool && !seenString && !seenTime && !seenOther
	onlyInt := seenInt && !seenReal && !seenBool && !seenString && !seenTime && !seenOther
	onlyBool := seenBool && !seenFloat && !seenString && !seenTime && !seenOther
	onlyString := seenString && !seenFloat && !seenBool && !seenTime && !seenOther
	onlyTime := seenTime && !seenFloat && !seenBool && !seenString && !seenOther
	allNull := !seenFloat && !seenBool && !seenString && !seenTime && !seenOther

	if onlyInt {
		data := make([]int64, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				nulls[i] = true
				continue
			}
			n, ok := integralValue(v)
			if !ok {
				nulls[i] = true
				continue
			}
			data[i] = n
		}
		s := series.NewInt64(name, data)
		copy(s.Nulls(), nulls)
		return s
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

	if onlyTime {
		data := make([]time.Time, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				nulls[i] = true
				continue
			}
			t, ok := v.(time.Time)
			if !ok {
				nulls[i] = true
				continue
			}
			data[i] = t
		}
		s := series.NewTime(name, data)
		copy(s.Nulls(), nulls)
		return s
	}

	if onlyBool {
		data := make([]bool, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				nulls[i] = true
				continue
			}
			b, ok := v.(bool)
			if !ok {
				nulls[i] = true
				continue
			}
			data[i] = b
		}
		s := series.NewBool(name, data)
		copy(s.Nulls(), nulls)
		return s
	}

	if onlyFloat {
		data := make([]float64, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				data[i] = math.NaN()
				nulls[i] = true
				continue
			}
			f, ok := jsonNumberValue(v)
			if !ok {
				data[i] = math.NaN()
				nulls[i] = true
				continue
			}
			data[i] = f
		}
		s := series.NewFloat64(name, data)
		copy(s.Nulls(), nulls)
		return s
	}

	if onlyString {
		data := make([]string, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				nulls[i] = true
				continue
			}
			s, ok := v.(string)
			if !ok {
				nulls[i] = true
				continue
			}
			data[i] = s
		}
		s := series.NewString(name, data)
		copy(s.Nulls(), nulls)
		return s
	}

	data := make([]string, len(vals))
	nulls := make([]bool, len(vals))
	for i, v := range vals {
		if v == nil {
			nulls[i] = true
			continue
		}
		switch val := v.(type) {
		case string:
			data[i] = val
		case []byte:
			data[i] = string(val)
		case time.Time:
			data[i] = val.Format(time.RFC3339Nano)
		case float64:
			data[i] = strconv.FormatFloat(val, 'f', -1, 64)
		case float32:
			data[i] = strconv.FormatFloat(float64(val), 'f', -1, 32)
		case int:
			data[i] = strconv.Itoa(val)
		case int64:
			data[i] = strconv.FormatInt(val, 10)
		case bool:
			data[i] = strconv.FormatBool(val)
		case json.Number:
			data[i] = val.String()
		default:
			b, err := json.Marshal(val)
			if err != nil {
				data[i] = fmt.Sprint(val)
			} else {
				data[i] = string(b)
			}
		}
	}
	s := series.NewString(name, data)
	copy(s.Nulls(), nulls)
	return s
}

func integralValue(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		if x > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case json.Number:
		n, err := x.Int64()
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

func jsonNumberValue(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func WriteJSON(df *dataframe.DataFrame, path string) error {
	if df == nil {
		return fmt.Errorf("godas: cannot write nil dataframe")
	}
	encWriter, err := createEncoded(path)
	if err != nil {
		return err
	}
	writeErr := writeJSONTo(df, encWriter)
	closeErr := encWriter.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func writeJSONTo(df *dataframe.DataFrame, w io.Writer) error {
	bw := bufio.NewWriterSize(w, 1<<20)
	names := df.ColumnNames()
	n := df.NRows()
	records := make([]map[string]any, n)
	for ri := 0; ri < n; ri++ {
		rec := make(map[string]any, len(names))
		for _, name := range names {
			rec[name] = df.MustCol(name).ValueAt(ri)
		}
		records[ri] = rec
	}
	enc := json.NewEncoder(bw)
	enc.SetIndent("", "  ")
	if err := enc.Encode(records); err != nil {
		return fmt.Errorf("godas: JSON encode: %w", err)
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("godas: JSON flush: %w", err)
	}
	return nil
}
