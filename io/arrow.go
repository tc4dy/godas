package io

import (
	"fmt"
	"math"
	"time"

	"github.com/apache/arrow/go/v14/arrow"
	"github.com/apache/arrow/go/v14/arrow/array"
	"github.com/apache/arrow/go/v14/arrow/memory"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/series"
)

func dataFrameToArrow(df *dataframe.DataFrame) (*arrow.Schema, arrow.Record, error) {
	if df == nil {
		return nil, nil, fmt.Errorf("godas: nil dataframe")
	}
	names := df.ColumnNames()
	fields := make([]arrow.Field, len(names))
	arrays := make([]arrow.Array, len(names))
	for i, name := range names {
		s := df.MustCol(name)
		switch s.DType() {
		case series.Float64:
			fields[i] = arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Float64}
			builder := array.NewFloat64Builder(memory.DefaultAllocator)
			raw := s.RawFloats()
			nulls := s.Nulls()
			for j, v := range raw {
				if s.IsNull(j) || nulls[j] {
					builder.AppendNull()
				} else {
					builder.Append(v)
				}
			}
			arrays[i] = builder.NewArray()
			builder.Release()
		case series.Int64:
			fields[i] = arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int64}
			builder := array.NewInt64Builder(memory.DefaultAllocator)
			raw := s.RawInts()
			for j, v := range raw {
				if s.IsNull(j) {
					builder.AppendNull()
				} else {
					builder.Append(v)
				}
			}
			arrays[i] = builder.NewArray()
			builder.Release()
		case series.String:
			fields[i] = arrow.Field{Name: name, Type: arrow.BinaryTypes.String}
			builder := array.NewStringBuilder(memory.DefaultAllocator)
			raw := s.RawStrings()
			for j, v := range raw {
				if s.IsNull(j) {
					builder.AppendNull()
				} else {
					builder.Append(v)
				}
			}
			arrays[i] = builder.NewArray()
			builder.Release()
		case series.Bool:
			fields[i] = arrow.Field{Name: name, Type: arrow.FixedWidthTypes.Boolean}
			builder := array.NewBooleanBuilder(memory.DefaultAllocator)
			raw := s.RawBools()
			for j, v := range raw {
				if s.IsNull(j) {
					builder.AppendNull()
				} else {
					builder.Append(v)
				}
			}
			arrays[i] = builder.NewArray()
			builder.Release()
		case series.Time:
			unit := arrow.Nanosecond
			for j := 0; j < s.Len(); j++ {
				if s.IsNull(j) {
					continue
				}
				t, _ := s.GetTime(j)
				if _, err := arrow.TimestampFromTime(t, arrow.Nanosecond); err != nil {
					unit = arrow.Microsecond
					break
				}
			}
			tsType := &arrow.TimestampType{Unit: unit, TimeZone: "UTC"}
			fields[i] = arrow.Field{Name: name, Type: tsType}
			builder := array.NewTimestampBuilder(memory.DefaultAllocator, tsType)
			for j := 0; j < s.Len(); j++ {
				if s.IsNull(j) {
					builder.AppendNull()
					continue
				}
				t, _ := s.GetTime(j)
				ts, err := arrow.TimestampFromTime(t, unit)
				if err != nil {
					arrays = append(arrays[:i], arrays[i+1:]...)
					builder.Release()
					for _, a := range arrays {
						if a != nil {
							a.Release()
						}
					}
					return nil, nil, fmt.Errorf("godas: column %q row %d: %w", name, j, err)
				}
				builder.Append(ts)
			}
			arrays[i] = builder.NewArray()
			builder.Release()
		default:
			for _, a := range arrays {
				if a != nil {
					a.Release()
				}
			}
			return nil, nil, fmt.Errorf("godas: unsupported column type %s for arrow", s.DType())
		}
	}
	schema := arrow.NewSchema(fields, nil)
	rec := array.NewRecord(schema, arrays, int64(df.NRows()))
	return schema, rec, nil
}

func emptySeriesForArrow(name string, dtype arrow.DataType) (*series.Series, error) {
	switch dtype.ID() {
	case arrow.FLOAT64, arrow.FLOAT32:
		return series.NewFloat64(name, []float64{}), nil
	case arrow.INT64, arrow.INT32, arrow.INT16, arrow.INT8, arrow.UINT64, arrow.UINT32, arrow.UINT16, arrow.UINT8:
		return series.NewInt64(name, []int64{}), nil
	case arrow.STRING, arrow.LARGE_STRING, arrow.BINARY, arrow.LARGE_BINARY:
		return series.NewString(name, []string{}), nil
	case arrow.BOOL:
		return series.NewBool(name, []bool{}), nil
	case arrow.TIMESTAMP:
		return series.NewTime(name, []time.Time{}), nil
	default:
		return nil, fmt.Errorf("godas: unsupported arrow type %s for column %q", dtype, name)
	}
}

func arrowChunksToSeries(name string, chunks []arrow.Array, fallback arrow.DataType) (*series.Series, error) {
	if len(chunks) == 0 {
		return emptySeriesForArrow(name, fallback)
	}
	total := 0
	for _, c := range chunks {
		if c == nil {
			continue
		}
		total += c.Len()
	}
	if total == 0 {
		return emptySeriesForArrow(name, chunks[0].DataType())
	}
	dtype := chunks[0].DataType()
	switch dtype.ID() {
	case arrow.FLOAT64:
		data := make([]float64, total)
		nulls := make([]bool, total)
		pos := 0
		for _, c := range chunks {
			if c == nil {
				continue
			}
			a, ok := c.(*array.Float64)
			if !ok {
				return nil, fmt.Errorf("godas: column %q chunk has type %T, expected float64", name, c)
			}
			for i := 0; i < a.Len(); i++ {
				if a.IsNull(i) {
					data[pos] = math.NaN()
					nulls[pos] = true
				} else {
					data[pos] = a.Value(i)
				}
				pos++
			}
		}
		s := series.NewFloat64(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	case arrow.FLOAT32:
		data := make([]float64, total)
		nulls := make([]bool, total)
		pos := 0
		for _, c := range chunks {
			if c == nil {
				continue
			}
			a, ok := c.(*array.Float32)
			if !ok {
				return nil, fmt.Errorf("godas: column %q chunk has type %T, expected float32", name, c)
			}
			for i := 0; i < a.Len(); i++ {
				if a.IsNull(i) {
					data[pos] = math.NaN()
					nulls[pos] = true
				} else {
					data[pos] = float64(a.Value(i))
				}
				pos++
			}
		}
		s := series.NewFloat64(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	case arrow.INT64, arrow.INT32, arrow.INT16, arrow.INT8, arrow.UINT64, arrow.UINT32, arrow.UINT16, arrow.UINT8:
		data := make([]int64, total)
		nulls := make([]bool, total)
		pos := 0
		for _, c := range chunks {
			if c == nil {
				continue
			}
			for i := 0; i < c.Len(); i++ {
				if c.IsNull(i) {
					nulls[pos] = true
					pos++
					continue
				}
				v, err := arrowIntValue(c, i)
				if err != nil {
					return nil, fmt.Errorf("godas: column %q row %d: %w", name, pos, err)
				}
				data[pos] = v
				pos++
			}
		}
		s := series.NewInt64(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	case arrow.STRING, arrow.LARGE_STRING, arrow.BINARY, arrow.LARGE_BINARY:
		data := make([]string, total)
		nulls := make([]bool, total)
		pos := 0
		for _, c := range chunks {
			if c == nil {
				continue
			}
			for i := 0; i < c.Len(); i++ {
				if c.IsNull(i) {
					nulls[pos] = true
					pos++
					continue
				}
				switch a := c.(type) {
				case *array.String:
					data[pos] = a.Value(i)
				case *array.LargeString:
					data[pos] = a.Value(i)
				case *array.Binary:
					data[pos] = string(a.Value(i))
				case *array.LargeBinary:
					data[pos] = string(a.Value(i))
				default:
					return nil, fmt.Errorf("godas: column %q chunk has unexpected string type %T", name, c)
				}
				pos++
			}
		}
		s := series.NewString(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	case arrow.BOOL:
		data := make([]bool, total)
		nulls := make([]bool, total)
		pos := 0
		for _, c := range chunks {
			if c == nil {
				continue
			}
			a, ok := c.(*array.Boolean)
			if !ok {
				return nil, fmt.Errorf("godas: column %q chunk has type %T, expected bool", name, c)
			}
			for i := 0; i < a.Len(); i++ {
				if a.IsNull(i) {
					nulls[pos] = true
				} else {
					data[pos] = a.Value(i)
				}
				pos++
			}
		}
		s := series.NewBool(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	case arrow.TIMESTAMP:
		tsType, ok := dtype.(*arrow.TimestampType)
		if !ok {
			return nil, fmt.Errorf("godas: column %q has invalid timestamp type %T", name, dtype)
		}
		data := make([]time.Time, total)
		nulls := make([]bool, total)
		pos := 0
		for _, c := range chunks {
			if c == nil {
				continue
			}
			a, ok := c.(*array.Timestamp)
			if !ok {
				return nil, fmt.Errorf("godas: column %q chunk has type %T, expected timestamp", name, c)
			}
			for i := 0; i < a.Len(); i++ {
				if a.IsNull(i) {
					nulls[pos] = true
				} else {
					data[pos] = a.Value(i).ToTime(tsType.Unit)
				}
				pos++
			}
		}
		s := series.NewTime(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	default:
		return nil, fmt.Errorf("godas: unsupported arrow type %s for column %q", dtype, name)
	}
}

func arrowIntValue(c arrow.Array, i int) (int64, error) {
	switch a := c.(type) {
	case *array.Int64:
		return a.Value(i), nil
	case *array.Int32:
		return int64(a.Value(i)), nil
	case *array.Int16:
		return int64(a.Value(i)), nil
	case *array.Int8:
		return int64(a.Value(i)), nil
	case *array.Uint64:
		v := a.Value(i)
		if v > math.MaxInt64 {
			return 0, fmt.Errorf("value %d overflows int64", v)
		}
		return int64(v), nil
	case *array.Uint32:
		return int64(a.Value(i)), nil
	case *array.Uint16:
		return int64(a.Value(i)), nil
	case *array.Uint8:
		return int64(a.Value(i)), nil
	default:
		return 0, fmt.Errorf("unexpected integer array %T", c)
	}
}
