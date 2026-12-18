package stats_test

import (
	"math"
	"testing"

	"github.com/tc4dy/godas/series"
	"github.com/tc4dy/godas/stats"
)

func TestStatsExtended(t *testing.T) {
	a := series.NewFloat64("a", []float64{1, 2, 3, 4})
	b := series.NewFloat64("b", []float64{2, 4, 6, 8})
	if got := stats.Covariance(a, b); math.Abs(got-10.0/3.0) > 1e-9 {
		t.Fatalf("unexpected covariance %v", got)
	}
	if got := stats.Corr(a, b); math.Abs(got-1.0) > 1e-9 {
		t.Fatalf("unexpected corr %v", got)
	}
	if got := stats.CountDistinct(series.NewString("s", []string{"a", "b", "a"})); got != 2 {
		t.Fatalf("unexpected distinct count %d", got)
	}
	if got := stats.Product(a); got != 24 {
		t.Fatal("product failed")
	}
	if got := stats.MissingCount(series.NewFloat64("n", []float64{1, math.NaN(), 3})); got != 1 {
		t.Fatalf("missing count %d", got)
	}
	if got := stats.MissingRatio(series.NewFloat64("n", []float64{1, math.NaN(), 3, math.NaN()})); got != 0.5 {
		t.Fatalf("missing ratio %v", got)
	}
	qs := stats.Quantiles(a, 0, 0.5, 1)
	if len(qs) != 3 || qs[0] != 1 || qs[1] != 2.5 || qs[2] != 4 {
		t.Fatalf("unexpected quantiles %v", qs)
	}
	if stats.Quantile(a, -1) == stats.Quantile(a, -1) {
		t.Fatal("expected NaN for bad quantile")
	}
	m, ok := stats.Mode(series.NewString("m", []string{"x", "y", "y"}))
	if !ok || m != "y" {
		t.Fatalf("mode failed %v %v", m, ok)
	}
	if stats.ArgMin(a) != 0 || stats.ArgMax(a) != 3 {
		t.Fatal("argmin/argmax failed")
	}
	vc := stats.ValueCounts(series.NewString("v", []string{"b", "a", "b"}))
	if len(vc) != 2 || vc[0].Value != "b" || vc[0].Count != 2 {
		t.Fatalf("value counts failed %+v", vc)
	}
	hist, err := stats.Histogram(a, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(hist) != 2 || hist[0].Count+hist[1].Count != 4 {
		t.Fatalf("histogram failed %+v", hist)
	}
	if _, err := stats.Histogram(series.NewString("s", []string{"a"}), 2); err == nil {
		t.Fatal("expected histogram type error")
	}
	edgesHist, err := stats.HistogramEdges(a, []float64{0, 2, 5})
	if err != nil || len(edgesHist) != 2 || edgesHist[0].Count != 1 || edgesHist[1].Count != 3 {
		t.Fatalf("histogram edges failed %+v %v", edgesHist, err)
	}
	if _, err := stats.HistogramEdges(a, []float64{0}); err == nil {
		t.Fatal("expected edges error")
	}
	if _, err := stats.HistogramEdges(a, []float64{0, 0}); err == nil {
		t.Fatal("expected ascending edges error")
	}
	outliers, err := stats.OutliersIQR(series.NewFloat64("o", []float64{1, 1, 1, 1, 100}), 1.5)
	if err != nil {
		t.Fatal(err)
	}
	if !outliers[4] {
		t.Fatalf("expected outlier %v", outliers)
	}
	zs, err := stats.OutliersZScore(series.NewFloat64("o", []float64{1, 1, 1, 1, 100}), 1.5)
	if err != nil {
		t.Fatal(err)
	}
	if !zs[4] {
		t.Fatalf("expected z outlier %v", zs)
	}
	if _, err := stats.OutliersIQR(series.NewString("o", []string{"a"}), 1.5); err == nil {
		t.Fatal("expected outlier type error")
	}
}

func TestDescribeCategorical(t *testing.T) {
	s := series.NewString("cat", []string{"a", "b", "a", "a"})
	s.Nulls()[3] = true
	sum := stats.Describe(s)
	if sum == nil || sum.Numeric {
		t.Fatalf("expected categorical summary %+v", sum)
	}
	if sum.Unique != 2 || sum.Top != "a" || sum.Freq != 2 || sum.Count != 3 || sum.NNull != 1 {
		t.Fatalf("unexpected summary %+v", sum)
	}
	if stats.Describe(nil) != nil {
		t.Fatal("expected nil summary")
	}
	nulls := series.NewString("n", []string{"", ""})
	nulls.Nulls()[0] = true
	nulls.Nulls()[1] = true
	allNull := stats.Describe(nulls)
	if allNull.Numeric || allNull.Count != 0 || allNull.Unique != 0 {
		t.Fatalf("unexpected all-null summary %+v", allNull)
	}
	numEmpty := stats.Describe(series.NewFloat64("x", []float64{}))
	if !numEmpty.Numeric || !math.IsNaN(numEmpty.Mean) {
		t.Fatal("expected numeric empty summary")
	}
}

func TestStatsRollingAndRank(t *testing.T) {
	s := series.NewFloat64("x", []float64{3, 1, 2})
	rm, err := stats.RollingMean(s, 2)
	if err != nil {
		t.Fatal(err)
	}
	if rm.RawFloats()[1] != 2 {
		t.Fatal("rolling mean failed")
	}
	if _, err := stats.RollingStd(s, 0); err == nil {
		t.Fatal("expected rolling error")
	}
	if _, err := stats.RollingMin(s, 0); err == nil {
		t.Fatal("expected rolling error")
	}
	if _, err := stats.RollingMax(s, 0); err == nil {
		t.Fatal("expected rolling error")
	}
	if _, err := stats.RollingSum(s, 0); err == nil {
		t.Fatal("expected rolling error")
	}
	r := stats.Rank(s, true)
	if r.RawFloats()[0] != 3 || r.RawFloats()[1] != 1 {
		t.Fatalf("rank failed %v", r.RawFloats())
	}
	pr := stats.PercentRank(s, false)
	if pr.RawFloats()[1] != 1 || math.Abs(pr.RawFloats()[0]-1.0/3.0) > 1e-9 {
		t.Fatalf("percent rank failed %v", pr.RawFloats())
	}
}
