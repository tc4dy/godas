package agg

import (
	"fmt"
	"math"
	"time"

	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/series"
	"github.com/tc4dy/godas/stats"
)

type Kind int

const (
	KindSum Kind = iota
	KindMean
	KindMin
	KindMax
	KindCount
	KindStd
	KindMedian
	KindFirst
	KindLast
	KindVar
	KindCountDistinct
	KindQuantile
	KindMode
	KindArgMin
	KindArgMax
	KindProduct
)

type Agg struct {
	col      string
	cols     []string
	kind     Kind
	alias    string
	explicit bool
	q        float64
	cond     expr.Expr
}

func makeAgg(kind Kind, col string, extra []string) Agg {
	cols := make([]string, 0, 1+len(extra))
	cols = append(cols, col)
	cols = append(cols, extra...)
	alias := kindPrefix(kind) + col
	if len(extra) > 0 {
		alias = ""
	}
	return Agg{col: col, cols: cols, kind: kind, alias: alias}
}

func kindPrefix(kind Kind) string {
	switch kind {
	case KindSum:
		return "sum_"
	case KindMean:
		return "mean_"
	case KindMin:
		return "min_"
	case KindMax:
		return "max_"
	case KindCount:
		return "count_"
	case KindStd:
		return "std_"
	case KindMedian:
		return "median_"
	case KindFirst:
		return "first_"
	case KindLast:
		return "last_"
	case KindVar:
		return "var_"
	case KindCountDistinct:
		return "count_distinct_"
	case KindQuantile:
		return "quantile_"
	case KindMode:
		return "mode_"
	case KindArgMin:
		return "argmin_"
	case KindArgMax:
		return "argmax_"
	case KindProduct:
		return "product_"
	default:
		return "agg_"
	}
}

func Sum(col string, extra ...string) Agg           { return makeAgg(KindSum, col, extra) }
func Mean(col string, extra ...string) Agg          { return makeAgg(KindMean, col, extra) }
func Min(col string, extra ...string) Agg           { return makeAgg(KindMin, col, extra) }
func Max(col string, extra ...string) Agg           { return makeAgg(KindMax, col, extra) }
func Count(col string, extra ...string) Agg         { return makeAgg(KindCount, col, extra) }
func Std(col string, extra ...string) Agg           { return makeAgg(KindStd, col, extra) }
func Median(col string, extra ...string) Agg        { return makeAgg(KindMedian, col, extra) }
func First(col string, extra ...string) Agg         { return makeAgg(KindFirst, col, extra) }
func Last(col string, extra ...string) Agg          { return makeAgg(KindLast, col, extra) }
func Var(col string, extra ...string) Agg           { return makeAgg(KindVar, col, extra) }
func Variance(col string, extra ...string) Agg      { return makeAgg(KindVar, col, extra) }
func CountDistinct(col string, extra ...string) Agg { return makeAgg(KindCountDistinct, col, extra) }
func Mode(col string, extra ...string) Agg          { return makeAgg(KindMode, col, extra) }
func ArgMin(col string, extra ...string) Agg        { return makeAgg(KindArgMin, col, extra) }
func ArgMax(col string, extra ...string) Agg        { return makeAgg(KindArgMax, col, extra) }
func Product(col string, extra ...string) Agg       { return makeAgg(KindProduct, col, extra) }

func Quantile(col string, q float64, extra ...string) Agg {
	a := makeAgg(KindQuantile, col, extra)
	a.q = q
	if a.alias != "" {
		a.alias = fmt.Sprintf("quantile_%s_%g", col, q)
	}
	return a
}

func Percentile(col string, p float64, extra ...string) Agg {
	return Quantile(col, p/100.0, extra...)
}

func withCondition(a Agg, cond expr.Expr) Agg {
	a.cond = cond
	return a
}

func SumIf(col string, cond expr.Expr) Agg  { return withCondition(Sum(col), cond) }
func MeanIf(col string, cond expr.Expr) Agg { return withCondition(Mean(col), cond) }
func CountIf(cond expr.Expr) Agg {
	a := makeAgg(KindCount, "", nil)
	a.cols = nil
	a.cond = cond
	a.alias = "count_if"
	return a
}
func MinIf(col string, cond expr.Expr) Agg { return withCondition(Min(col), cond) }
func MaxIf(col string, cond expr.Expr) Agg { return withCondition(Max(col), cond) }
func StdIf(col string, cond expr.Expr) Agg { return withCondition(Std(col), cond) }
func VarIf(col string, cond expr.Expr) Agg { return withCondition(Var(col), cond) }

func (a Agg) As(alias string) Agg {
	a.alias = alias
	a.explicit = true
	return a
}

func (a Agg) Col() string {
	if a.col != "" {
		return a.col
	}
	if len(a.cols) > 0 {
		return a.cols[0]
	}
	return ""
}

func (a Agg) Cols() []string {
	out := make([]string, len(a.cols))
	copy(out, a.cols)
	return out
}

func (a Agg) Alias() string     { return a.alias }
func (a Agg) Kind() Kind        { return a.kind }
func (a Agg) Cond() expr.Expr   { return a.cond }
func (a Agg) Quantile() float64 { return a.q }

func (a Agg) Expand() []Agg {
	if len(a.cols) <= 1 {
		return []Agg{a}
	}
	out := make([]Agg, len(a.cols))
	for i, c := range a.cols {
		na := a
		na.col = c
		na.cols = []string{c}
		if a.explicit && a.alias != "" {
			na.alias = a.alias + "_" + c
		} else {
			na.alias = kindPrefix(a.kind) + c
			if a.kind == KindQuantile {
				na.alias = fmt.Sprintf("quantile_%s_%g", c, a.q)
			}
		}
		out[i] = na
	}
	return out
}

func (a Agg) ResultDType(src *series.Series) series.DType {
	switch a.kind {
	case KindFirst, KindLast, KindMode:
		if src != nil {
			return src.DType()
		}
		return series.Float64
	case KindCount, KindCountDistinct, KindArgMin, KindArgMax:
		return series.Int64
	default:
		return series.Float64
	}
}

func requiresNumeric(kind Kind) bool {
	switch kind {
	case KindSum, KindMean, KindMin, KindMax, KindStd, KindMedian, KindVar, KindQuantile, KindProduct:
		return true
	default:
		return false
	}
}

func (a Agg) Evaluate(s *series.Series) (any, error) {
	if s == nil {
		return nil, fmt.Errorf("godas: aggregation %q received nil series", a.alias)
	}
	if a.kind == KindQuantile && (a.q < 0 || a.q > 1 || math.IsNaN(a.q)) {
		return nil, fmt.Errorf("godas: quantile %v out of range [0,1]", a.q)
	}
	if requiresNumeric(a.kind) && !s.IsNumeric() {
		return nil, fmt.Errorf("godas: aggregation %q requires numeric column, got %s", a.alias, s.DType())
	}
	switch a.kind {
	case KindSum:
		return stats.Sum(s), nil
	case KindMean:
		return stats.Mean(s), nil
	case KindMin:
		if stats.Count(s) == 0 {
			return math.NaN(), nil
		}
		return minAny(s, false), nil
	case KindMax:
		if stats.Count(s) == 0 {
			return math.NaN(), nil
		}
		return minAny(s, true), nil
	case KindCount:
		return int64(stats.Count(s)), nil
	case KindCountDistinct:
		return int64(stats.CountDistinct(s)), nil
	case KindStd:
		return stats.Std(s), nil
	case KindMedian:
		return stats.Median(s), nil
	case KindVar:
		return stats.Var(s), nil
	case KindQuantile:
		if stats.Count(s) == 0 {
			return math.NaN(), nil
		}
		return stats.Quantile(s, a.q), nil
	case KindProduct:
		return stats.Product(s), nil
	case KindFirst:
		return firstLast(s, false), nil
	case KindLast:
		return firstLast(s, true), nil
	case KindMode:
		v, ok := stats.Mode(s)
		if !ok {
			return nil, nil
		}
		return v, nil
	case KindArgMin:
		idx := stats.ArgMin(s)
		if idx < 0 {
			return nil, nil
		}
		return int64(idx), nil
	case KindArgMax:
		idx := stats.ArgMax(s)
		if idx < 0 {
			return nil, nil
		}
		return int64(idx), nil
	default:
		return nil, fmt.Errorf("godas: unknown aggregation kind %d", a.kind)
	}
}

func minAny(s *series.Series, wantLargest bool) any {
	switch s.DType() {
	case series.Float64:
		if wantLargest {
			return stats.Max(s)
		}
		return stats.Min(s)
	case series.Int64:
		best := int64(0)
		found := false
		for i := 0; i < s.Len(); i++ {
			v, ok := s.GetInt64(i)
			if !ok {
				continue
			}
			if !found || (wantLargest && v > best) || (!wantLargest && v < best) {
				best = v
				found = true
			}
		}
		if !found {
			return nil
		}
		return best
	default:
		return nil
	}
}

func firstLast(s *series.Series, last bool) any {
	n := s.Len()
	for k := 0; k < n; k++ {
		i := k
		if last {
			i = n - 1 - k
		}
		if !s.IsNull(i) {
			return s.ValueAt(i)
		}
	}
	return nil
}

func (a Agg) Apply(s *series.Series) (float64, error) {
	v, err := a.Evaluate(s)
	if err != nil {
		return math.NaN(), err
	}
	if v == nil {
		return math.NaN(), nil
	}
	switch x := v.(type) {
	case float64:
		return x, nil
	case int64:
		return float64(x), nil
	case bool:
		if x {
			return 1.0, nil
		}
		return 0.0, nil
	case time.Time:
		return float64(x.UnixNano()), nil
	case string:
		return math.NaN(), fmt.Errorf("godas: aggregation %q cannot produce numeric result from string value %q", a.alias, x)
	default:
		return math.NaN(), fmt.Errorf("godas: aggregation %q produced unsupported value %T", a.alias, v)
	}
}
