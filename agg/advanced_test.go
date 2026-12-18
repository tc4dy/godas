package agg_test

import (
	"math"
	"testing"

	"github.com/tc4dy/godas/agg"
	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/series"
)

func TestAggExtendedEvaluate(t *testing.T) {
	s := series.NewFloat64("x", []float64{1, 2, 2, 4})
	if v, err := agg.CountDistinct("x").Evaluate(s); err != nil || v.(int64) != 3 {
		t.Fatalf("count distinct failed %v %v", v, err)
	}
	if v, err := agg.Variance("x").Evaluate(s); err != nil || math.Abs(v.(float64)-19.0/12.0) > 1e-9 {
		t.Fatalf("variance failed %v %v", v, err)
	}
	if v, err := agg.Quantile("x", 0.5).Evaluate(s); err != nil || v.(float64) != 2 {
		t.Fatalf("quantile failed %v %v", v, err)
	}
	if v, err := agg.Percentile("x", 50).Evaluate(s); err != nil || v.(float64) != 2 {
		t.Fatalf("percentile failed %v %v", v, err)
	}
	if v, err := agg.Mode("x").Evaluate(s); err != nil || v.(float64) != 2 {
		t.Fatalf("mode failed %v %v", v, err)
	}
	if v, err := agg.Mode("x").Evaluate(series.NewFloat64("e", []float64{})); err != nil || v != nil {
		t.Fatalf("empty mode failed %v %v", v, err)
	}
	if v, err := agg.ArgMin("x").Evaluate(s); err != nil || v.(int64) != 0 {
		t.Fatalf("argmin failed %v %v", v, err)
	}
	if v, err := agg.ArgMax("x").Evaluate(s); err != nil || v.(int64) != 3 {
		t.Fatalf("argmax failed %v %v", v, err)
	}
	if v, err := agg.Product("x").Evaluate(s); err != nil || v.(float64) != 16 {
		t.Fatalf("product failed %v %v", v, err)
	}
	if _, err := agg.Quantile("x", 2).Evaluate(s); err == nil {
		t.Fatal("expected quantile range error")
	}
	if _, err := agg.Sum("x").Evaluate(series.NewString("s", []string{"a"})); err == nil {
		t.Fatal("expected numeric error")
	}
	if _, err := agg.Sum("x").Evaluate(nil); err == nil {
		t.Fatal("expected nil error")
	}
	if agg.Sum("a", "b").Cols()[0] != "a" {
		t.Fatal("cols failed")
	}
	if len(agg.Sum("a", "b").Expand()) != 2 {
		t.Fatal("expand failed")
	}
	exp := agg.Sum("a", "b").As("total").Expand()
	if exp[0].Alias() != "total_a" || exp[1].Alias() != "total_b" {
		t.Fatalf("unexpected expanded aliases %v %v", exp[0].Alias(), exp[1].Alias())
	}
	f1 := agg.Sum("a", "b").Expand()[0]
	if f1.Alias() != "sum_a" {
		t.Fatalf("unexpected default alias %q", f1.Alias())
	}
	q := agg.Quantile("a", 0.5).Expand()[0]
	if q.Alias() != "quantile_a_0.5" {
		t.Fatalf("unexpected quantile alias %q", q.Alias())
	}
}

func TestAggConditionsAndGroupBy(t *testing.T) {
	cat := series.NewString("cat", []string{"A", "A", "B", "B"})
	val := series.NewFloat64("val", []float64{1, 2, 3, 4})
	df, err := dataframe.New(cat, val)
	if err != nil {
		t.Fatal(err)
	}
	res, err := df.GroupBy("cat").Aggregate(
		agg.SumIf("val", expr.Col("val").Gt(1)),
		agg.MeanIf("val", expr.Col("val").Gt(1)),
		agg.CountIf(expr.Col("val").Gt(2)).As("count_val"),
		agg.MinIf("val", expr.Col("val").Gt(0)),
		agg.MaxIf("val", expr.Col("val").Gt(0)),
		agg.StdIf("val", expr.Col("val").Gt(0)),
		agg.VarIf("val", expr.Col("val").Gt(0)),
	)
	if err != nil {
		t.Fatal(err)
	}
	if res.NRows() != 2 {
		t.Fatalf("expected 2 groups, got %d", res.NRows())
	}
	sum := res.MustCol("sum_val")
	if sum.RawFloats()[0] != 2 {
		t.Fatalf("unexpected conditional sum %v", sum.RawFloats())
	}
	cnt := res.MustCol("count_val")
	if cnt.DType() != series.Int64 {
		t.Fatalf("expected int64 count, got %s", cnt.DType())
	}
	if cnt.RawInts()[0] != 0 {
		t.Fatalf("unexpected countif %v", cnt.RawInts())
	}
	if res.NRows() != 2 {
		t.Fatal("row count changed")
	}
	if res.MustCol("cat").RawStrings()[0] != "A" {
		t.Fatal("group key missing")
	}
}

func TestAggMultiColumnAndNoGroup(t *testing.T) {
	a := series.NewFloat64("a", []float64{1, 2})
	b := series.NewFloat64("b", []float64{3, 4})
	df, _ := dataframe.New(a, b)
	res, err := df.GroupBy().Aggregate(agg.Sum("a", "b"), agg.Count(""))
	if err != nil {
		t.Fatal(err)
	}
	if res.NRows() != 1 || res.NCols() != 3 {
		t.Fatalf("unexpected shape %d x %d", res.NRows(), res.NCols())
	}
	if res.MustCol("sum_a").RawFloats()[0] != 3 || res.MustCol("sum_b").RawFloats()[0] != 7 {
		t.Fatal("multi-column sum failed")
	}
	if res.MustCol("count_").DType() != series.Int64 || res.MustCol("count_").RawInts()[0] != 2 {
		t.Fatal("count failed")
	}
	if _, err := df.GroupBy("missing").Aggregate(agg.Sum("a")); err == nil {
		t.Fatal("expected missing key error")
	}
	if _, err := df.GroupBy("a").Aggregate(agg.Sum("missing")); err == nil {
		t.Fatal("expected missing column error")
	}
	if _, err := df.GroupBy("a").Aggregate(agg.Sum("")); err == nil {
		t.Fatal("expected empty column error")
	}
	if _, err := df.GroupBy("a").Aggregate(agg.Count("").As("")); err == nil {
		t.Fatal("expected empty alias error")
	}
	if _, err := df.Aggregate(agg.Sum("a")); err != nil {
		t.Fatal(err)
	}
}
