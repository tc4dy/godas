package series

import (
	"fmt"
	"math"
	"sort"
	"time"
)

func (s *Series) Shift(n int) *Series {
	out := &Series{name: s.name, dtype: s.dtype, len: s.len}
	out.nulls = make([]bool, s.len)
	for i := range out.nulls {
		out.nulls[i] = true
	}
	switch s.dtype {
	case Float64:
		out.floats = make([]float64, s.len)
	case Int64:
		out.ints = make([]int64, s.len)
	case String:
		out.strs = make([]string, s.len)
	case Bool:
		out.bools = make([]bool, s.len)
	case Time:
		out.times = make([]time.Time, s.len)
	}
	for i := 0; i < s.len; i++ {
		src := i - n
		if src < 0 || src >= s.len || s.nullAt(src) {
			continue
		}
		out.nulls[i] = false
		switch s.dtype {
		case Float64:
			out.floats[i] = s.floats[src]
		case Int64:
			out.ints[i] = s.ints[src]
		case String:
			out.strs[i] = s.strs[src]
		case Bool:
			out.bools[i] = s.bools[src]
		case Time:
			out.times[i] = s.times[src]
		}
	}
	return out
}

func (s *Series) Diff(periods int) (*Series, error) {
	if periods < 1 {
		return nil, fmt.Errorf("godas: diff periods must be at least 1, got %d", periods)
	}
	if !s.IsNumeric() {
		return nil, fmt.Errorf("godas: diff requires numeric series, got %s", s.dtype)
	}
	out := &Series{name: s.name, dtype: s.dtype, len: s.len, nulls: make([]bool, s.len)}
	for i := range out.nulls {
		out.nulls[i] = true
	}
	if s.dtype == Float64 {
		out.floats = make([]float64, s.len)
		for i := periods; i < s.len; i++ {
			a, aok := s.GetFloat64(i)
			b, bok := s.GetFloat64(i - periods)
			if !aok || !bok {
				continue
			}
			out.floats[i] = a - b
			out.nulls[i] = false
		}
		return out, nil
	}
	out.ints = make([]int64, s.len)
	for i := periods; i < s.len; i++ {
		a, aok := s.GetInt64(i)
		b, bok := s.GetInt64(i - periods)
		if !aok || !bok {
			continue
		}
		out.ints[i] = a - b
		out.nulls[i] = false
	}
	return out, nil
}

func (s *Series) CumSum() (*Series, error) {
	if !s.IsNumeric() {
		return nil, fmt.Errorf("godas: cumsum requires numeric series, got %s", s.dtype)
	}
	out := &Series{name: s.name, dtype: s.dtype, len: s.len, nulls: make([]bool, s.len)}
	if s.dtype == Float64 {
		out.floats = make([]float64, s.len)
		total := 0.0
		for i := 0; i < s.len; i++ {
			v, ok := s.GetFloat64(i)
			if !ok {
				out.floats[i] = math.NaN()
				out.nulls[i] = true
				continue
			}
			total += v
			out.floats[i] = total
		}
		return out, nil
	}
	out.ints = make([]int64, s.len)
	var total int64
	for i := 0; i < s.len; i++ {
		v, ok := s.GetInt64(i)
		if !ok {
			out.nulls[i] = true
			continue
		}
		total += v
		out.ints[i] = total
	}
	return out, nil
}

func (s *Series) rolling(window int, fn func([]float64) (float64, bool)) (*Series, error) {
	if window < 1 {
		return nil, fmt.Errorf("godas: rolling window must be at least 1, got %d", window)
	}
	if !s.IsNumeric() {
		return nil, fmt.Errorf("godas: rolling window requires numeric series, got %s", s.dtype)
	}
	out := &Series{name: s.name, dtype: Float64, len: s.len, floats: make([]float64, s.len), nulls: make([]bool, s.len)}
	buf := make([]float64, 0, window)
	for i := 0; i < s.len; i++ {
		out.floats[i] = math.NaN()
		if i < window-1 {
			out.nulls[i] = true
			continue
		}
		buf = buf[:0]
		for j := i - window + 1; j <= i; j++ {
			if v, ok := s.GetFloat64(j); ok {
				buf = append(buf, v)
			}
		}
		v, ok := fn(buf)
		if !ok || math.IsNaN(v) {
			out.nulls[i] = true
			continue
		}
		out.floats[i] = v
	}
	return out, nil
}

func (s *Series) RollingSum(window int) (*Series, error) {
	return s.rolling(window, func(vals []float64) (float64, bool) {
		if len(vals) == 0 {
			return 0, false
		}
		sum := 0.0
		for _, v := range vals {
			sum += v
		}
		return sum, true
	})
}

func (s *Series) RollingMean(window int) (*Series, error) {
	return s.rolling(window, func(vals []float64) (float64, bool) {
		if len(vals) == 0 {
			return 0, false
		}
		sum := 0.0
		for _, v := range vals {
			sum += v
		}
		return sum / float64(len(vals)), true
	})
}

func (s *Series) RollingStd(window int) (*Series, error) {
	return s.rolling(window, func(vals []float64) (float64, bool) {
		if len(vals) < 2 {
			return 0, false
		}
		mean := 0.0
		for _, v := range vals {
			mean += v
		}
		mean /= float64(len(vals))
		variance := 0.0
		for _, v := range vals {
			d := v - mean
			variance += d * d
		}
		return math.Sqrt(variance / float64(len(vals)-1)), true
	})
}

func (s *Series) RollingMin(window int) (*Series, error) {
	return s.rolling(window, func(vals []float64) (float64, bool) {
		if len(vals) == 0 {
			return 0, false
		}
		m := vals[0]
		for _, v := range vals[1:] {
			if v < m {
				m = v
			}
		}
		return m, true
	})
}

func (s *Series) RollingMax(window int) (*Series, error) {
	return s.rolling(window, func(vals []float64) (float64, bool) {
		if len(vals) == 0 {
			return 0, false
		}
		m := vals[0]
		for _, v := range vals[1:] {
			if v > m {
				m = v
			}
		}
		return m, true
	})
}

func compareAt(s *Series, i, j int) int {
	switch s.dtype {
	case Float64:
		a, b := s.floats[i], s.floats[j]
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	case Int64:
		a, b := s.ints[i], s.ints[j]
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	case String:
		if s.strs[i] < s.strs[j] {
			return -1
		}
		if s.strs[i] > s.strs[j] {
			return 1
		}
		return 0
	case Bool:
		if s.bools[i] == s.bools[j] {
			return 0
		}
		if !s.bools[i] {
			return -1
		}
		return 1
	case Time:
		if s.times[i].Before(s.times[j]) {
			return -1
		}
		if s.times[i].After(s.times[j]) {
			return 1
		}
		return 0
	}
	return 0
}

func (s *Series) Rank(ascending bool) *Series {
	out := &Series{name: s.name, dtype: Float64, len: s.len, floats: make([]float64, s.len), nulls: make([]bool, s.len)}
	idx := make([]int, 0, s.len)
	for i := 0; i < s.len; i++ {
		if s.nullAt(i) {
			out.floats[i] = math.NaN()
			out.nulls[i] = true
			continue
		}
		idx = append(idx, i)
	}
	sort.SliceStable(idx, func(a, b int) bool {
		cmp := compareAt(s, idx[a], idx[b])
		if ascending {
			return cmp < 0
		}
		return cmp > 0
	})
	for i := 0; i < len(idx); {
		j := i
		for j+1 < len(idx) && compareAt(s, idx[i], idx[j+1]) == 0 {
			j++
		}
		avg := (float64(i+1) + float64(j+1)) / 2
		for k := i; k <= j; k++ {
			out.floats[idx[k]] = avg
		}
		i = j + 1
	}
	return out
}

func (s *Series) PercentRank(ascending bool) *Series {
	ranks := s.Rank(ascending)
	count := 0
	for i := 0; i < s.len; i++ {
		if !s.nullAt(i) {
			count++
		}
	}
	out := &Series{name: s.name, dtype: Float64, len: s.len, floats: make([]float64, s.len), nulls: make([]bool, s.len)}
	for i := 0; i < s.len; i++ {
		if s.nullAt(i) || count == 0 {
			out.floats[i] = math.NaN()
			out.nulls[i] = true
			continue
		}
		out.floats[i] = ranks.floats[i] / float64(count)
	}
	return out
}
