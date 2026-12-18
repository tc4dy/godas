package series

import (
	"fmt"
	"math"
)

func (s *Series) Compare(i, j int) int {
	if i < 0 || i >= s.len || j < 0 || j >= s.len {
		panic(fmt.Sprintf("godas: compare indices [%d,%d] out of bounds for series length %d", i, j, s.len))
	}
	return compareAt(s, i, j)
}

func (s *Series) Map(fn func(any) (any, error)) (*Series, error) {
	if fn == nil {
		return nil, fmt.Errorf("godas: map function cannot be nil")
	}
	vals := make([]any, s.len)
	for i := 0; i < s.len; i++ {
		if s.nullAt(i) {
			vals[i] = nil
			continue
		}
		v, err := fn(s.ValueAt(i))
		if err != nil {
			return nil, fmt.Errorf("godas: map column %q row %d: %w", s.name, i, err)
		}
		vals[i] = v
	}
	out, err := FromValues(s.name, vals)
	if err != nil {
		return nil, fmt.Errorf("godas: map column %q: %w", s.name, err)
	}
	return out, nil
}

func (s *Series) Apply(fn func(any) (any, error)) (*Series, error) {
	return s.Map(fn)
}

func (s *Series) Unique() []any {
	seen := make(map[any]struct{}, s.len)
	out := make([]any, 0)
	for i := 0; i < s.len; i++ {
		if s.nullAt(i) {
			continue
		}
		v := s.ValueAt(i)
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

func (s *Series) Mean() float64 {
	total := 0.0
	count := 0
	for i := 0; i < s.len; i++ {
		if v, ok := s.GetFloat64(i); ok {
			total += v
			count++
		}
	}
	if count == 0 {
		return math.NaN()
	}
	return total / float64(count)
}

func (s *Series) Sum() float64 {
	total := 0.0
	for i := 0; i < s.len; i++ {
		if v, ok := s.GetFloat64(i); ok {
			total += v
		}
	}
	return total
}

func (s *Series) Min() float64 {
	best := math.Inf(1)
	found := false
	for i := 0; i < s.len; i++ {
		if v, ok := s.GetFloat64(i); ok {
			if v < best {
				best = v
			}
			found = true
		}
	}
	if !found {
		return math.NaN()
	}
	return best
}

func (s *Series) Max() float64 {
	best := math.Inf(-1)
	found := false
	for i := 0; i < s.len; i++ {
		if v, ok := s.GetFloat64(i); ok {
			if v > best {
				best = v
			}
			found = true
		}
	}
	if !found {
		return math.NaN()
	}
	return best
}

func (s *Series) DropNull() *Series {
	mask := make([]bool, s.len)
	for i := 0; i < s.len; i++ {
		mask[i] = !s.nullAt(i)
	}
	return s.Filter(mask)
}

func (s *Series) FillNA(value any) (*Series, error) {
	return s.FillNull(value)
}
