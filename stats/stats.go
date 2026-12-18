package stats

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/tc4dy/godas/series"
)

type Summary struct {
	Count   int
	Mean    float64
	Std     float64
	Min     float64
	Q25     float64
	Median  float64
	Q75     float64
	Max     float64
	NNull   int
	Kind    series.DType
	Numeric bool
	Unique  int
	Top     any
	Freq    int
}

func Describe(s *series.Series) *Summary {
	if s == nil {
		return nil
	}
	if !(s.DType() == series.Float64 || s.DType() == series.Int64) {
		vc := ValueCounts(s)
		summary := &Summary{
			Kind:    s.DType(),
			Numeric: false,
			NNull:   NullCount(s),
			Count:   s.Len() - NullCount(s),
		}
		seen := make(map[any]struct{})
		for i := 0; i < s.Len(); i++ {
			if !s.IsNull(i) {
				seen[s.ValueAt(i)] = struct{}{}
			}
		}
		summary.Unique = len(seen)
		if len(vc) > 0 {
			summary.Top = vc[0].Value
			summary.Freq = vc[0].Count
		}
		return summary
	}
	vals := make([]float64, 0, s.Len())
	nulls := 0
	for i := 0; i < s.Len(); i++ {
		v, ok := s.GetFloat64(i)
		if !ok {
			nulls++
			continue
		}
		vals = append(vals, v)
	}
	if len(vals) == 0 {
		return &Summary{Kind: s.DType(), Numeric: true, NNull: nulls, Mean: math.NaN(), Std: math.NaN(), Min: math.NaN(), Q25: math.NaN(), Median: math.NaN(), Q75: math.NaN(), Max: math.NaN()}
	}
	sort.Float64s(vals)
	sum := 0.0
	for _, v := range vals {
		sum += v
	}
	n := float64(len(vals))
	mean := sum / n
	variance := 0.0
	for _, v := range vals {
		d := v - mean
		variance += d * d
	}
	std := 0.0
	if n > 1 {
		std = math.Sqrt(variance / (n - 1))
	}
	return &Summary{
		Count:   len(vals),
		Mean:    mean,
		Std:     std,
		Min:     vals[0],
		Q25:     percentile(vals, 0.25),
		Median:  percentile(vals, 0.50),
		Q75:     percentile(vals, 0.75),
		Max:     vals[len(vals)-1],
		NNull:   nulls,
		Kind:    s.DType(),
		Numeric: true,
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	if p < 0 || p > 1 || math.IsNaN(p) {
		return math.NaN()
	}
	idx := p * float64(len(sorted)-1)
	lo := int(math.Floor(idx))
	hi := int(math.Ceil(idx))
	if lo == hi {
		return sorted[lo]
	}
	return sorted[lo]*(float64(hi)-idx) + sorted[hi]*(idx-float64(lo))
}

func numericValues(s *series.Series) []float64 {
	vals := make([]float64, 0, s.Len())
	for i := 0; i < s.Len(); i++ {
		if v, ok := s.GetFloat64(i); ok {
			vals = append(vals, v)
		}
	}
	return vals
}

func Sum(s *series.Series) float64 {
	total := 0.0
	for i := 0; i < s.Len(); i++ {
		if v, ok := s.GetFloat64(i); ok {
			total += v
		}
	}
	return total
}

func Mean(s *series.Series) float64 {
	total := 0.0
	count := 0
	for i := 0; i < s.Len(); i++ {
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

func Min(s *series.Series) float64 {
	min := math.Inf(1)
	found := false
	for i := 0; i < s.Len(); i++ {
		if v, ok := s.GetFloat64(i); ok {
			if v < min {
				min = v
			}
			found = true
		}
	}
	if !found {
		return math.NaN()
	}
	return min
}

func Max(s *series.Series) float64 {
	max := math.Inf(-1)
	found := false
	for i := 0; i < s.Len(); i++ {
		if v, ok := s.GetFloat64(i); ok {
			if v > max {
				max = v
			}
			found = true
		}
	}
	if !found {
		return math.NaN()
	}
	return max
}

func Std(s *series.Series) float64 {
	return math.Sqrt(Var(s))
}

func Var(s *series.Series) float64 {
	vals := numericValues(s)
	if len(vals) < 2 {
		return math.NaN()
	}
	m := 0.0
	for _, v := range vals {
		m += v
	}
	m /= float64(len(vals))
	variance := 0.0
	for _, v := range vals {
		d := v - m
		variance += d * d
	}
	return variance / float64(len(vals)-1)
}

func Median(s *series.Series) float64 {
	return Quantile(s, 0.5)
}

func Quantile(s *series.Series, q float64) float64 {
	if q < 0 || q > 1 || math.IsNaN(q) {
		return math.NaN()
	}
	vals := numericValues(s)
	if len(vals) == 0 {
		return math.NaN()
	}
	sort.Float64s(vals)
	return percentile(vals, q)
}

func Quantiles(s *series.Series, qs ...float64) []float64 {
	out := make([]float64, len(qs))
	if len(qs) == 0 {
		return out
	}
	vals := numericValues(s)
	sort.Float64s(vals)
	for i, q := range qs {
		out[i] = percentile(vals, q)
	}
	return out
}

func Count(s *series.Series) int {
	n := 0
	for i := 0; i < s.Len(); i++ {
		if !s.IsNull(i) {
			n++
		}
	}
	return n
}

func NullCount(s *series.Series) int {
	n := 0
	for i := 0; i < s.Len(); i++ {
		if s.IsNull(i) {
			n++
		}
	}
	return n
}

func MissingCount(s *series.Series) int {
	return NullCount(s)
}

func MissingRatio(s *series.Series) float64 {
	if s.Len() == 0 {
		return 0
	}
	return float64(NullCount(s)) / float64(s.Len())
}

func CountDistinct(s *series.Series) int {
	seen := make(map[any]struct{})
	for i := 0; i < s.Len(); i++ {
		if !s.IsNull(i) {
			seen[s.ValueAt(i)] = struct{}{}
		}
	}
	return len(seen)
}

func Product(s *series.Series) float64 {
	prod := 1.0
	found := false
	for i := 0; i < s.Len(); i++ {
		if v, ok := s.GetFloat64(i); ok {
			prod *= v
			found = true
		}
	}
	if !found {
		return math.NaN()
	}
	return prod
}

func Corr(a, b *series.Series) float64 {
	if a.Len() != b.Len() {
		return math.NaN()
	}
	n := a.Len()
	sumA, sumB, sumAB, sumA2, sumB2 := 0.0, 0.0, 0.0, 0.0, 0.0
	count := 0
	for i := 0; i < n; i++ {
		av, aok := a.GetFloat64(i)
		bv, bok := b.GetFloat64(i)
		if !aok || !bok {
			continue
		}
		sumA += av
		sumB += bv
		sumAB += av * bv
		sumA2 += av * av
		sumB2 += bv * bv
		count++
	}
	if count == 0 {
		return math.NaN()
	}
	fn := float64(count)
	num := fn*sumAB - sumA*sumB
	den := math.Sqrt((fn*sumA2 - sumA*sumA) * (fn*sumB2 - sumB*sumB))
	if math.IsNaN(den) || den == 0 {
		return math.NaN()
	}
	return num / den
}

func Covariance(a, b *series.Series) float64 {
	if a.Len() != b.Len() {
		return math.NaN()
	}
	xs := make([]float64, 0, a.Len())
	ys := make([]float64, 0, b.Len())
	for i := 0; i < a.Len(); i++ {
		av, aok := a.GetFloat64(i)
		bv, bok := b.GetFloat64(i)
		if !aok || !bok {
			continue
		}
		xs = append(xs, av)
		ys = append(ys, bv)
	}
	if len(xs) < 2 {
		return math.NaN()
	}
	meanX, meanY := 0.0, 0.0
	for i := range xs {
		meanX += xs[i]
		meanY += ys[i]
	}
	meanX /= float64(len(xs))
	meanY /= float64(len(xs))
	cov := 0.0
	for i := range xs {
		cov += (xs[i] - meanX) * (ys[i] - meanY)
	}
	return cov / float64(len(xs)-1)
}

type ValueCount struct {
	Value any
	Count int
	Ratio float64
}

func valueLess(dtype series.DType, a, b any) bool {
	switch dtype {
	case series.Float64:
		return a.(float64) < b.(float64)
	case series.Int64:
		return a.(int64) < b.(int64)
	case series.String:
		return a.(string) < b.(string)
	case series.Bool:
		x, y := a.(bool), b.(bool)
		return !x && y
	case series.Time:
		x, y := a.(time.Time), b.(time.Time)
		return x.Before(y)
	}
	return false
}

func ValueCounts(s *series.Series) []ValueCount {
	counts := make(map[any]int)
	nonNull := 0
	raw := rawValueAccessor(s)
	for i := 0; i < s.Len(); i++ {
		if s.IsNull(i) {
			continue
		}
		counts[raw(i)]++
		nonNull++
	}
	out := make([]ValueCount, 0, len(counts))
	for v, c := range counts {
		ratio := 0.0
		if nonNull > 0 {
			ratio = float64(c) / float64(nonNull)
		}
		out = append(out, ValueCount{Value: v, Count: c, Ratio: ratio})
	}
	dtype := s.DType()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return valueLess(dtype, out[i].Value, out[j].Value)
	})
	return out
}

func rawValueAccessor(s *series.Series) func(int) any {
	switch s.DType() {
	case series.Float64:
		raw := s.RawFloats()
		return func(i int) any { return raw[i] }
	case series.Int64:
		raw := s.RawInts()
		return func(i int) any { return raw[i] }
	case series.String:
		raw := s.RawStrings()
		return func(i int) any { return raw[i] }
	case series.Bool:
		raw := s.RawBools()
		return func(i int) any { return raw[i] }
	case series.Time:
		raw := s.RawTimes()
		return func(i int) any { return raw[i] }
	default:
		return func(i int) any { return s.ValueAt(i) }
	}
}

func Mode(s *series.Series) (any, bool) {
	vc := ValueCounts(s)
	if len(vc) == 0 {
		return nil, false
	}
	return vc[0].Value, true
}

func ArgMin(s *series.Series) int {
	best := -1
	raw := rawValueAccessor(s)
	dtype := s.DType()
	for i := 0; i < s.Len(); i++ {
		if s.IsNull(i) {
			continue
		}
		if best == -1 || valueLess(dtype, raw(i), raw(best)) {
			best = i
		}
	}
	return best
}

func ArgMax(s *series.Series) int {
	best := -1
	raw := rawValueAccessor(s)
	dtype := s.DType()
	for i := 0; i < s.Len(); i++ {
		if s.IsNull(i) {
			continue
		}
		if best == -1 || valueLess(dtype, raw(best), raw(i)) {
			best = i
		}
	}
	return best
}

type HistogramBin struct {
	Lower float64
	Upper float64
	Count int
}

func Histogram(s *series.Series, bins int) ([]HistogramBin, error) {
	if !(s.DType() == series.Float64 || s.DType() == series.Int64) {
		return nil, fmt.Errorf("godas: histogram requires numeric series, got %s", s.DType())
	}
	if bins < 1 {
		return nil, fmt.Errorf("godas: histogram bins must be at least 1, got %d", bins)
	}
	vals := numericValues(s)
	if len(vals) == 0 {
		return []HistogramBin{}, nil
	}
	lo, hi := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < lo {
			lo = v
		}
		if v > hi {
			hi = v
		}
	}
	width := (hi - lo) / float64(bins)
	if width == 0 {
		width = 1
	}
	out := make([]HistogramBin, bins)
	for i := range out {
		out[i].Lower = lo + float64(i)*width
		out[i].Upper = lo + float64(i+1)*width
	}
	for _, v := range vals {
		idx := int((v - lo) / width)
		if idx >= bins {
			idx = bins - 1
		}
		if idx < 0 {
			idx = 0
		}
		out[idx].Count++
	}
	return out, nil
}

func HistogramEdges(s *series.Series, edges []float64) ([]HistogramBin, error) {
	if !(s.DType() == series.Float64 || s.DType() == series.Int64) {
		return nil, fmt.Errorf("godas: histogram requires numeric series, got %s", s.DType())
	}
	if len(edges) < 2 {
		return nil, fmt.Errorf("godas: histogram edges need at least 2 values")
	}
	for i := 1; i < len(edges); i++ {
		if !(edges[i] > edges[i-1]) {
			return nil, fmt.Errorf("godas: histogram edges must be strictly ascending")
		}
	}
	out := make([]HistogramBin, len(edges)-1)
	for i := range out {
		out[i].Lower = edges[i]
		out[i].Upper = edges[i+1]
	}
	for i := 0; i < s.Len(); i++ {
		v, ok := s.GetFloat64(i)
		if !ok {
			continue
		}
		if v < edges[0] || v > edges[len(edges)-1] {
			continue
		}
		for b := 0; b < len(out); b++ {
			last := b == len(out)-1
			if v >= out[b].Lower && (v < out[b].Upper || (last && v <= out[b].Upper)) {
				out[b].Count++
				break
			}
		}
	}
	return out, nil
}

func OutliersIQR(s *series.Series, k float64) ([]bool, error) {
	if !(s.DType() == series.Float64 || s.DType() == series.Int64) {
		return nil, fmt.Errorf("godas: outlier detection requires numeric series, got %s", s.DType())
	}
	if k <= 0 || math.IsNaN(k) {
		return nil, fmt.Errorf("godas: outlier multiplier must be positive")
	}
	mask := make([]bool, s.Len())
	vals := numericValues(s)
	if len(vals) == 0 {
		return mask, nil
	}
	sort.Float64s(vals)
	q1 := percentile(vals, 0.25)
	q3 := percentile(vals, 0.75)
	iqr := q3 - q1
	lo := q1 - k*iqr
	hi := q3 + k*iqr
	for i := 0; i < s.Len(); i++ {
		v, ok := s.GetFloat64(i)
		if !ok {
			continue
		}
		mask[i] = v < lo || v > hi
	}
	return mask, nil
}

func OutliersZScore(s *series.Series, threshold float64) ([]bool, error) {
	if !(s.DType() == series.Float64 || s.DType() == series.Int64) {
		return nil, fmt.Errorf("godas: outlier detection requires numeric series, got %s", s.DType())
	}
	if threshold <= 0 || math.IsNaN(threshold) {
		return nil, fmt.Errorf("godas: z-score threshold must be positive")
	}
	mask := make([]bool, s.Len())
	vals := numericValues(s)
	if len(vals) < 2 {
		return mask, nil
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
	std := math.Sqrt(variance / float64(len(vals)-1))
	if std == 0 || math.IsNaN(std) {
		return mask, nil
	}
	for i := 0; i < s.Len(); i++ {
		v, ok := s.GetFloat64(i)
		if !ok {
			continue
		}
		if math.Abs(v-mean)/std > threshold {
			mask[i] = true
		}
	}
	return mask, nil
}

func Rank(s *series.Series, ascending bool) *series.Series {
	return s.Rank(ascending)
}

func PercentRank(s *series.Series, ascending bool) *series.Series {
	return s.PercentRank(ascending)
}

func RollingMean(s *series.Series, window int) (*series.Series, error) {
	return s.RollingMean(window)
}

func RollingStd(s *series.Series, window int) (*series.Series, error) {
	return s.RollingStd(window)
}

func RollingMin(s *series.Series, window int) (*series.Series, error) {
	return s.RollingMin(window)
}

func RollingMax(s *series.Series, window int) (*series.Series, error) {
	return s.RollingMax(window)
}

func RollingSum(s *series.Series, window int) (*series.Series, error) {
	return s.RollingSum(window)
}
