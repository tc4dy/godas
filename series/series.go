package series

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"
)

type DType int

const (
	Float64 DType = iota
	Int64
	String
	Bool
	Time
)

func (d DType) String() string {
	switch d {
	case Float64:
		return "float64"
	case Int64:
		return "int64"
	case String:
		return "string"
	case Bool:
		return "bool"
	case Time:
		return "time"
	default:
		return "unknown"
	}
}

type Series struct {
	name   string
	dtype  DType
	floats []float64
	ints   []int64
	strs   []string
	bools  []bool
	times  []time.Time
	nulls  []bool
	len    int
}

func NewFloat64(name string, data []float64) *Series {
	nulls := make([]bool, len(data))
	for i, v := range data {
		if math.IsNaN(v) {
			nulls[i] = true
		}
	}
	return &Series{name: name, dtype: Float64, floats: data, nulls: nulls, len: len(data)}
}

func NewInt64(name string, data []int64) *Series {
	return &Series{name: name, dtype: Int64, ints: data, nulls: make([]bool, len(data)), len: len(data)}
}

func NewString(name string, data []string) *Series {
	return &Series{name: name, dtype: String, strs: data, nulls: make([]bool, len(data)), len: len(data)}
}

func NewBool(name string, data []bool) *Series {
	return &Series{name: name, dtype: Bool, bools: data, nulls: make([]bool, len(data)), len: len(data)}
}

func NewTime(name string, data []time.Time) *Series {
	return &Series{name: name, dtype: Time, times: data, nulls: make([]bool, len(data)), len: len(data)}
}

func (s *Series) Name() string      { return s.name }
func (s *Series) DType() DType      { return s.dtype }
func (s *Series) Len() int          { return s.len }
func (s *Series) IsNull(i int) bool { return s.nullAt(i) }

func (s *Series) nullAt(i int) bool {
	return s.nulls[i] || (s.dtype == Float64 && math.IsNaN(s.floats[i]))
}

func (s *Series) SetName(name string) *Series {
	s.name = name
	return s
}

func (s *Series) GetFloat64(i int) (float64, bool) {
	if s.nullAt(i) {
		return 0, false
	}
	switch s.dtype {
	case Float64:
		return s.floats[i], true
	case Int64:
		return float64(s.ints[i]), true
	default:
		return 0, false
	}
}

func (s *Series) GetInt64(i int) (int64, bool) {
	if s.nullAt(i) {
		return 0, false
	}
	switch s.dtype {
	case Int64:
		return s.ints[i], true
	case Float64:
		if s.floats[i] != math.Trunc(s.floats[i]) || math.IsInf(s.floats[i], 0) {
			return 0, false
		}
		return int64(s.floats[i]), true
	default:
		return 0, false
	}
}

func (s *Series) GetString(i int) (string, bool) {
	if s.nullAt(i) {
		return "", false
	}
	switch s.dtype {
	case String:
		return s.strs[i], true
	case Float64:
		return strconv.FormatFloat(s.floats[i], 'f', -1, 64), true
	case Int64:
		return strconv.FormatInt(s.ints[i], 10), true
	case Bool:
		return strconv.FormatBool(s.bools[i]), true
	case Time:
		return s.times[i].Format(time.RFC3339Nano), true
	default:
		return "", false
	}
}

func (s *Series) GetBool(i int) (bool, bool) {
	if s.nullAt(i) || s.dtype != Bool {
		return false, false
	}
	return s.bools[i], true
}

func (s *Series) GetTime(i int) (time.Time, bool) {
	if s.nullAt(i) || s.dtype != Time {
		return time.Time{}, false
	}
	return s.times[i], true
}

func (s *Series) RawFloats() []float64  { return s.floats }
func (s *Series) RawInts() []int64      { return s.ints }
func (s *Series) RawStrings() []string  { return s.strs }
func (s *Series) RawBools() []bool      { return s.bools }
func (s *Series) RawTimes() []time.Time { return s.times }
func (s *Series) Nulls() []bool         { return s.nulls }

func (s *Series) HasNulls() bool {
	for i := 0; i < s.len; i++ {
		if s.nullAt(i) {
			return true
		}
	}
	return false
}

func (s *Series) Filter(mask []bool) *Series {
	if len(mask) != s.len {
		panic(fmt.Sprintf("godas: mask length %d does not match series length %d", len(mask), s.len))
	}
	count := 0
	for _, b := range mask {
		if b {
			count++
		}
	}
	out := &Series{name: s.name, dtype: s.dtype, len: count, nulls: make([]bool, count)}
	idx := 0
	switch s.dtype {
	case Float64:
		out.floats = make([]float64, count)
		for i, b := range mask {
			if !b {
				continue
			}
			if s.nullAt(i) {
				out.floats[idx] = math.NaN()
				out.nulls[idx] = true
			} else {
				out.floats[idx] = s.floats[i]
			}
			idx++
		}
	case Int64:
		out.ints = make([]int64, count)
		for i, b := range mask {
			if !b {
				continue
			}
			if s.nullAt(i) {
				out.nulls[idx] = true
			} else {
				out.ints[idx] = s.ints[i]
			}
			idx++
		}
	case String:
		out.strs = make([]string, count)
		for i, b := range mask {
			if !b {
				continue
			}
			if s.nullAt(i) {
				out.nulls[idx] = true
			} else {
				out.strs[idx] = s.strs[i]
			}
			idx++
		}
	case Bool:
		out.bools = make([]bool, count)
		for i, b := range mask {
			if !b {
				continue
			}
			if s.nullAt(i) {
				out.nulls[idx] = true
			} else {
				out.bools[idx] = s.bools[i]
			}
			idx++
		}
	case Time:
		out.times = make([]time.Time, count)
		for i, b := range mask {
			if !b {
				continue
			}
			if s.nullAt(i) {
				out.nulls[idx] = true
			} else {
				out.times[idx] = s.times[i]
			}
			idx++
		}
	}
	return out
}

func (s *Series) Slice(start, end int) *Series {
	if start < 0 || end > s.len || start > end {
		panic(fmt.Sprintf("godas: slice [%d:%d] out of bounds for series length %d", start, end, s.len))
	}
	count := end - start
	out := &Series{name: s.name, dtype: s.dtype, len: count, nulls: make([]bool, count)}
	copy(out.nulls, s.nulls[start:end])
	switch s.dtype {
	case Float64:
		out.floats = make([]float64, count)
		copy(out.floats, s.floats[start:end])
	case Int64:
		out.ints = make([]int64, count)
		copy(out.ints, s.ints[start:end])
	case String:
		out.strs = make([]string, count)
		copy(out.strs, s.strs[start:end])
	case Bool:
		out.bools = make([]bool, count)
		copy(out.bools, s.bools[start:end])
	case Time:
		out.times = make([]time.Time, count)
		copy(out.times, s.times[start:end])
	}
	return out
}

func (s *Series) SortedIndices(ascending bool) []int {
	n := s.len
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	nulls := make([]bool, n)
	for i := 0; i < n; i++ {
		nulls[i] = s.nullAt(i)
	}
	sort.SliceStable(idx, func(a, b int) bool {
		ia, ib := idx[a], idx[b]
		na, nb := nulls[ia], nulls[ib]
		if na || nb {
			return !na && nb
		}
		switch s.dtype {
		case Float64:
			if ascending {
				return s.floats[ia] < s.floats[ib]
			}
			return s.floats[ia] > s.floats[ib]
		case Int64:
			if ascending {
				return s.ints[ia] < s.ints[ib]
			}
			return s.ints[ia] > s.ints[ib]
		case String:
			if ascending {
				return s.strs[ia] < s.strs[ib]
			}
			return s.strs[ia] > s.strs[ib]
		case Bool:
			if ascending {
				return !s.bools[ia] && s.bools[ib]
			}
			return s.bools[ia] && !s.bools[ib]
		case Time:
			if ascending {
				return s.times[ia].Before(s.times[ib])
			}
			return s.times[ia].After(s.times[ib])
		}
		return false
	})
	return idx
}

func (s *Series) Reorder(indices []int) *Series {
	n := len(indices)
	out := &Series{name: s.name, dtype: s.dtype, len: n, nulls: make([]bool, n)}
	switch s.dtype {
	case Float64:
		out.floats = make([]float64, n)
		for i, idx := range indices {
			if idx < 0 || idx >= s.len || s.nullAt(idx) {
				out.floats[i] = math.NaN()
				out.nulls[i] = true
				continue
			}
			out.floats[i] = s.floats[idx]
		}
	case Int64:
		out.ints = make([]int64, n)
		for i, idx := range indices {
			if idx < 0 || idx >= s.len || s.nullAt(idx) {
				out.nulls[i] = true
				continue
			}
			out.ints[i] = s.ints[idx]
		}
	case String:
		out.strs = make([]string, n)
		for i, idx := range indices {
			if idx < 0 || idx >= s.len || s.nullAt(idx) {
				out.nulls[i] = true
				continue
			}
			out.strs[i] = s.strs[idx]
		}
	case Bool:
		out.bools = make([]bool, n)
		for i, idx := range indices {
			if idx < 0 || idx >= s.len || s.nullAt(idx) {
				out.nulls[i] = true
				continue
			}
			out.bools[i] = s.bools[idx]
		}
	case Time:
		out.times = make([]time.Time, n)
		for i, idx := range indices {
			if idx < 0 || idx >= s.len || s.nullAt(idx) {
				out.nulls[i] = true
				continue
			}
			out.times[i] = s.times[idx]
		}
	}
	return out
}

func (s *Series) Append(other *Series) (*Series, error) {
	if other == nil {
		return nil, fmt.Errorf("godas: cannot append nil series")
	}
	if s.dtype != other.dtype {
		return nil, fmt.Errorf("godas: cannot append series of type %s to %s", other.dtype, s.dtype)
	}
	total := s.len + other.len
	out := &Series{name: s.name, dtype: s.dtype, len: total, nulls: make([]bool, total)}
	copy(out.nulls, s.nulls)
	copy(out.nulls[s.len:], other.nulls)
	switch s.dtype {
	case Float64:
		out.floats = make([]float64, total)
		copy(out.floats, s.floats)
		copy(out.floats[s.len:], other.floats)
	case Int64:
		out.ints = make([]int64, total)
		copy(out.ints, s.ints)
		copy(out.ints[s.len:], other.ints)
	case String:
		out.strs = make([]string, total)
		copy(out.strs, s.strs)
		copy(out.strs[s.len:], other.strs)
	case Bool:
		out.bools = make([]bool, total)
		copy(out.bools, s.bools)
		copy(out.bools[s.len:], other.bools)
	case Time:
		out.times = make([]time.Time, total)
		copy(out.times, s.times)
		copy(out.times[s.len:], other.times)
	}
	return out, nil
}

func (s *Series) Clone() *Series {
	out := &Series{name: s.name, dtype: s.dtype, len: s.len, nulls: make([]bool, s.len)}
	copy(out.nulls, s.nulls)
	switch s.dtype {
	case Float64:
		out.floats = make([]float64, s.len)
		copy(out.floats, s.floats)
	case Int64:
		out.ints = make([]int64, s.len)
		copy(out.ints, s.ints)
	case String:
		out.strs = make([]string, s.len)
		copy(out.strs, s.strs)
	case Bool:
		out.bools = make([]bool, s.len)
		copy(out.bools, s.bools)
	case Time:
		out.times = make([]time.Time, s.len)
		copy(out.times, s.times)
	}
	return out
}

func (s *Series) ValueAt(i int) any {
	if s.nullAt(i) {
		return nil
	}
	switch s.dtype {
	case Float64:
		return s.floats[i]
	case Int64:
		return s.ints[i]
	case String:
		return s.strs[i]
	case Bool:
		return s.bools[i]
	case Time:
		return s.times[i]
	}
	return nil
}

func (s *Series) StringAt(i int) string {
	if s.nullAt(i) {
		return "null"
	}
	switch s.dtype {
	case Float64:
		return strconv.FormatFloat(s.floats[i], 'f', 4, 64)
	case Int64:
		return strconv.FormatInt(s.ints[i], 10)
	case String:
		return s.strs[i]
	case Bool:
		return strconv.FormatBool(s.bools[i])
	case Time:
		return s.times[i].Format(time.RFC3339Nano)
	default:
		return "null"
	}
}
