package series

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"
)

func Coerce(d DType, v any) (any, error) {
	switch d {
	case Float64:
		f, err := toFloat64(v)
		if err != nil {
			return nil, err
		}
		return f, nil
	case Int64:
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		return n, nil
	case String:
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("godas: cannot use %T as string value", v)
		}
		return s, nil
	case Bool:
		b, ok := v.(bool)
		if !ok {
			return nil, fmt.Errorf("godas: cannot use %T as bool value", v)
		}
		return b, nil
	case Time:
		t, err := toTime(v)
		if err != nil {
			return nil, err
		}
		return t, nil
	default:
		return nil, fmt.Errorf("godas: unknown dtype %d", d)
	}
}

func toFloat64(v any) (float64, error) {
	switch x := v.(type) {
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case int:
		return float64(x), nil
	case int8:
		return float64(x), nil
	case int16:
		return float64(x), nil
	case int32:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case uint:
		return float64(x), nil
	case uint8:
		return float64(x), nil
	case uint16:
		return float64(x), nil
	case uint32:
		return float64(x), nil
	case uint64:
		return float64(x), nil
	default:
		return 0, fmt.Errorf("godas: cannot use %T as float64 value", v)
	}
}

func toInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int64:
		return x, nil
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, fmt.Errorf("godas: value %d overflows int64", x)
		}
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return 0, fmt.Errorf("godas: value %d overflows int64", x)
		}
		return int64(x), nil
	case float32:
		return floatToInt64(float64(x))
	case float64:
		return floatToInt64(x)
	default:
		return 0, fmt.Errorf("godas: cannot use %T as int64 value", v)
	}
}

func floatToInt64(f float64) (int64, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("godas: non-finite float cannot be converted to int64")
	}
	if f != math.Trunc(f) {
		return 0, fmt.Errorf("godas: value %v is not an integer", f)
	}
	if f < math.MinInt64 || f >= math.MaxInt64 {
		return 0, fmt.Errorf("godas: value %v overflows int64", f)
	}
	return int64(f), nil
}

func toTime(v any) (time.Time, error) {
	switch x := v.(type) {
	case time.Time:
		return x, nil
	case string:
		t, err := time.Parse(time.RFC3339Nano, x)
		if err != nil {
			return time.Time{}, fmt.Errorf("godas: cannot parse time %q: %w", x, err)
		}
		return t, nil
	case int64:
		return time.Unix(x, 0).UTC(), nil
	case int:
		return time.Unix(int64(x), 0).UTC(), nil
	default:
		return time.Time{}, fmt.Errorf("godas: cannot use %T as time value", v)
	}
}

func FromValues(name string, values []any) (*Series, error) {
	n := len(values)
	allFloat := true
	hasFloat := false
	allInt := true
	allString := true
	allBool := true
	allTime := true
	anyValue := false
	for _, v := range values {
		if v == nil {
			continue
		}
		anyValue = true
		if _, ok := v.(float64); ok {
			hasFloat = true
		}
		if _, ok := v.(float32); ok {
			allInt = false
			hasFloat = true
		}
		if _, err := toFloat64(v); err != nil {
			allFloat = false
			allInt = false
		} else if _, err := toInt64(v); err != nil {
			allInt = false
		}
		if _, ok := v.(string); !ok {
			allString = false
		}
		if _, ok := v.(bool); !ok {
			allBool = false
		}
		if _, ok := v.(time.Time); !ok {
			allTime = false
		}
	}
	if !anyValue {
		nulls := make([]bool, n)
		for i := range nulls {
			nulls[i] = true
		}
		s := NewString(name, make([]string, n))
		copy(s.nulls, nulls)
		return s, nil
	}
	if allTime {
		data := make([]time.Time, n)
		nulls := make([]bool, n)
		for i, v := range values {
			if v == nil {
				nulls[i] = true
				continue
			}
			data[i] = v.(time.Time)
		}
		s := NewTime(name, data)
		copy(s.nulls, nulls)
		return s, nil
	}
	if allInt && !hasFloat {
		data := make([]int64, n)
		nulls := make([]bool, n)
		for i, v := range values {
			if v == nil {
				nulls[i] = true
				continue
			}
			iv, err := toInt64(v)
			if err != nil {
				nulls[i] = true
				continue
			}
			data[i] = iv
		}
		s := NewInt64(name, data)
		copy(s.nulls, nulls)
		return s, nil
	}
	if allFloat {
		data := make([]float64, n)
		nulls := make([]bool, n)
		for i, v := range values {
			if v == nil {
				data[i] = math.NaN()
				nulls[i] = true
				continue
			}
			fv, err := toFloat64(v)
			if err != nil {
				data[i] = math.NaN()
				nulls[i] = true
				continue
			}
			data[i] = fv
		}
		s := NewFloat64(name, data)
		copy(s.nulls, nulls)
		return s, nil
	}
	if allBool {
		data := make([]bool, n)
		nulls := make([]bool, n)
		for i, v := range values {
			if v == nil {
				nulls[i] = true
				continue
			}
			data[i] = v.(bool)
		}
		s := NewBool(name, data)
		copy(s.nulls, nulls)
		return s, nil
	}
	if allString {
		data := make([]string, n)
		nulls := make([]bool, n)
		for i, v := range values {
			if v == nil {
				nulls[i] = true
				continue
			}
			data[i] = v.(string)
		}
		s := NewString(name, data)
		copy(s.nulls, nulls)
		return s, nil
	}
	data := make([]string, n)
	nulls := make([]bool, n)
	for i, v := range values {
		if v == nil {
			nulls[i] = true
			continue
		}
		switch x := v.(type) {
		case string:
			data[i] = x
		case float64:
			data[i] = strconv.FormatFloat(x, 'f', -1, 64)
		case float32:
			data[i] = strconv.FormatFloat(float64(x), 'f', -1, 32)
		case int:
			data[i] = strconv.Itoa(x)
		case int64:
			data[i] = strconv.FormatInt(x, 10)
		case int32:
			data[i] = strconv.FormatInt(int64(x), 10)
		case bool:
			data[i] = strconv.FormatBool(x)
		case time.Time:
			data[i] = x.Format(time.RFC3339Nano)
		default:
			b, err := json.Marshal(x)
			if err != nil {
				data[i] = fmt.Sprint(x)
			} else {
				data[i] = string(b)
			}
		}
	}
	s := NewString(name, data)
	copy(s.nulls, nulls)
	return s, nil
}

func (s *Series) Cast(target DType) (*Series, error) {
	if target == s.dtype {
		return s.Clone(), nil
	}
	n := s.len
	if target == String {
		data := make([]string, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			if s.nullAt(i) {
				nulls[i] = true
				continue
			}
			switch s.dtype {
			case Int64:
				data[i] = strconv.FormatInt(s.ints[i], 10)
			case Float64:
				data[i] = strconv.FormatFloat(s.floats[i], 'f', -1, 64)
			case Bool:
				data[i] = strconv.FormatBool(s.bools[i])
			case Time:
				data[i] = s.times[i].Format(time.RFC3339Nano)
			case String:
				data[i] = s.strs[i]
			}
		}
		out := NewString(s.name, data)
		copy(out.nulls, nulls)
		return out, nil
	}
	switch target {
	case Float64:
		data := make([]float64, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			if s.nullAt(i) {
				data[i] = math.NaN()
				nulls[i] = true
				continue
			}
			v, err := s.rawFloat(i)
			if err != nil {
				return nil, fmt.Errorf("godas: cast column %q to float64: row %d: %w", s.name, i, err)
			}
			data[i] = v
		}
		out := NewFloat64(s.name, data)
		copy(out.nulls, nulls)
		return out, nil
	case Int64:
		data := make([]int64, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			if s.nullAt(i) {
				nulls[i] = true
				continue
			}
			v, err := s.rawInt(i)
			if err != nil {
				return nil, fmt.Errorf("godas: cast column %q to int64: row %d: %w", s.name, i, err)
			}
			data[i] = v
		}
		out := NewInt64(s.name, data)
		copy(out.nulls, nulls)
		return out, nil
	case Bool:
		data := make([]bool, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			if s.nullAt(i) {
				nulls[i] = true
				continue
			}
			v, err := s.rawBool(i)
			if err != nil {
				return nil, fmt.Errorf("godas: cast column %q to bool: row %d: %w", s.name, i, err)
			}
			data[i] = v
		}
		out := NewBool(s.name, data)
		copy(out.nulls, nulls)
		return out, nil
	case Time:
		data := make([]time.Time, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			if s.nullAt(i) {
				nulls[i] = true
				continue
			}
			v, err := s.rawTime(i)
			if err != nil {
				return nil, fmt.Errorf("godas: cast column %q to time: row %d: %w", s.name, i, err)
			}
			data[i] = v
		}
		out := NewTime(s.name, data)
		copy(out.nulls, nulls)
		return out, nil
	default:
		return nil, fmt.Errorf("godas: unsupported cast target %s", target)
	}
}

func (s *Series) rawFloat(i int) (float64, error) {
	switch s.dtype {
	case Float64:
		return s.floats[i], nil
	case Int64:
		return float64(s.ints[i]), nil
	case String:
		v, err := strconv.ParseFloat(s.strs[i], 64)
		if err != nil {
			return 0, fmt.Errorf("cannot parse %q as float64", s.strs[i])
		}
		return v, nil
	default:
		return 0, fmt.Errorf("cannot convert %s to float64", s.dtype)
	}
}

func (s *Series) rawInt(i int) (int64, error) {
	switch s.dtype {
	case Int64:
		return s.ints[i], nil
	case Float64:
		return floatToInt64(s.floats[i])
	case String:
		v, err := strconv.ParseInt(s.strs[i], 10, 64)
		if err != nil {
			return 0, fmt.Errorf("cannot parse %q as int64", s.strs[i])
		}
		return v, nil
	case Time:
		return s.times[i].Unix(), nil
	default:
		return 0, fmt.Errorf("cannot convert %s to int64", s.dtype)
	}
}

func (s *Series) rawBool(i int) (bool, error) {
	switch s.dtype {
	case Bool:
		return s.bools[i], nil
	case Int64:
		return s.ints[i] != 0, nil
	case Float64:
		return s.floats[i] != 0, nil
	case String:
		v, err := strconv.ParseBool(s.strs[i])
		if err != nil {
			return false, fmt.Errorf("cannot parse %q as bool", s.strs[i])
		}
		return v, nil
	default:
		return false, fmt.Errorf("cannot convert %s to bool", s.dtype)
	}
}

func (s *Series) rawTime(i int) (time.Time, error) {
	switch s.dtype {
	case Time:
		return s.times[i], nil
	case String:
		t, err := time.Parse(time.RFC3339Nano, s.strs[i])
		if err != nil {
			return time.Time{}, fmt.Errorf("cannot parse %q as time", s.strs[i])
		}
		return t, nil
	case Int64:
		return time.Unix(s.ints[i], 0).UTC(), nil
	default:
		return time.Time{}, fmt.Errorf("cannot convert %s to time", s.dtype)
	}
}

func (s *Series) FillNull(value any) (*Series, error) {
	if value == nil {
		return s.Clone(), nil
	}
	coerced, err := Coerce(s.dtype, value)
	if err != nil {
		return nil, fmt.Errorf("godas: fill column %q: %w", s.name, err)
	}
	out := s.Clone()
	for i := 0; i < out.len; i++ {
		if !out.nullAt(i) {
			continue
		}
		out.nulls[i] = false
		switch out.dtype {
		case Float64:
			out.floats[i] = coerced.(float64)
		case Int64:
			out.ints[i] = coerced.(int64)
		case String:
			out.strs[i] = coerced.(string)
		case Bool:
			out.bools[i] = coerced.(bool)
		case Time:
			out.times[i] = coerced.(time.Time)
		}
	}
	return out, nil
}

func (s *Series) Replace(oldVal, newVal any) (*Series, error) {
	var oldCoerced any
	var err error
	if oldVal != nil {
		oldCoerced, err = Coerce(s.dtype, oldVal)
		if err != nil {
			return nil, fmt.Errorf("godas: replace in column %q: %w", s.name, err)
		}
	}
	var newCoerced any
	if newVal != nil {
		newCoerced, err = Coerce(s.dtype, newVal)
		if err != nil {
			return nil, fmt.Errorf("godas: replace in column %q: %w", s.name, err)
		}
	}
	out := &Series{name: s.name, dtype: s.dtype, len: s.len, nulls: make([]bool, s.len)}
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
	for i := 0; i < s.len; i++ {
		isNull := s.nullAt(i)
		match := false
		if oldVal == nil {
			match = isNull
		} else if !isNull {
			match = rawEqual(s, i, oldCoerced)
		}
		if !match {
			if isNull {
				out.nulls[i] = true
			}
			continue
		}
		if newVal == nil {
			out.nulls[i] = true
			switch out.dtype {
			case Float64:
				out.floats[i] = math.NaN()
			case Int64:
				out.ints[i] = 0
			case String:
				out.strs[i] = ""
			case Bool:
				out.bools[i] = false
			case Time:
				out.times[i] = time.Time{}
			}
			continue
		}
		out.nulls[i] = false
		switch out.dtype {
		case Float64:
			out.floats[i] = newCoerced.(float64)
		case Int64:
			out.ints[i] = newCoerced.(int64)
		case String:
			out.strs[i] = newCoerced.(string)
		case Bool:
			out.bools[i] = newCoerced.(bool)
		case Time:
			out.times[i] = newCoerced.(time.Time)
		}
	}
	return out, nil
}

func rawEqual(s *Series, i int, v any) bool {
	switch s.dtype {
	case Float64:
		return s.floats[i] == v.(float64)
	case Int64:
		return s.ints[i] == v.(int64)
	case String:
		return s.strs[i] == v.(string)
	case Bool:
		return s.bools[i] == v.(bool)
	case Time:
		return s.times[i].Equal(v.(time.Time))
	}
	return false
}

func (s *Series) Clip(low, high float64) (*Series, error) {
	if math.IsNaN(low) || math.IsNaN(high) {
		return nil, fmt.Errorf("godas: clip bounds cannot be NaN")
	}
	if low > high {
		return nil, fmt.Errorf("godas: clip lower bound %v exceeds upper bound %v", low, high)
	}
	out := s.Clone()
	switch s.dtype {
	case Float64:
		for i := 0; i < out.len; i++ {
			if out.nullAt(i) {
				continue
			}
			v := out.floats[i]
			if v < low {
				v = low
			}
			if v > high {
				v = high
			}
			out.floats[i] = v
		}
		return out, nil
	case Int64:
		minInt := math.Ceil(low)
		upperInt := math.Floor(high)
		for i := 0; i < out.len; i++ {
			if out.nullAt(i) {
				continue
			}
			v := out.ints[i]
			if minInt > math.MinInt64 && float64(v) < minInt {
				if minInt >= math.MaxInt64 {
					out.ints[i] = math.MaxInt64
				} else {
					out.ints[i] = int64(minInt)
				}
				continue
			}
			if upperInt < math.MaxInt64 && float64(v) > upperInt {
				if upperInt <= math.MinInt64 {
					out.ints[i] = math.MinInt64
				} else {
					out.ints[i] = int64(upperInt)
				}
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("godas: clip requires numeric column, got %s", s.dtype)
	}
}

func (s *Series) IsNumeric() bool {
	return s.dtype == Float64 || s.dtype == Int64
}
