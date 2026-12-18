package dataframe_test

import (
	"context"
	"math"
	"testing"

	"github.com/tc4dy/godas/agg"
	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/series"
)

func TestDataFrameColumnOps(t *testing.T) {
	a := series.NewFloat64("a", []float64{1, 2, 3})
	b := series.NewString("b", []string{"x", "y", "z"})
	c := series.NewInt64("c", []int64{10, 20, 30})
	df, err := dataframe.New(a, b)
	if err != nil {
		t.Fatal(err)
	}
	renamed, err := df.RenameAll(map[string]string{"a": "A", "b": "B"})
	if err != nil {
		t.Fatal(err)
	}
	if !renamed.HasCol("A") || !renamed.HasCol("B") || renamed.HasCol("a") {
		t.Fatalf("unexpected renamed columns %v", renamed.ColumnNames())
	}
	if _, err := df.RenameAll(map[string]string{"a": "b"}); err == nil {
		t.Fatal("expected rename conflict")
	}
	if _, err := df.RenameAll(map[string]string{"missing": "x"}); err == nil {
		t.Fatal("expected missing rename error")
	}
	if _, err := df.RenameAll(map[string]string{"a": ""}); err == nil {
		t.Fatal("expected empty rename error")
	}
	inserted, err := df.WithColumnAt(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := inserted.ColumnNames(); len(got) != 3 || got[0] != "a" || got[1] != "c" || got[2] != "b" {
		t.Fatalf("unexpected insert order %v", got)
	}
	replaced, err := df.WithColumnAt(c, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := replaced.ColumnNames(); len(got) != 3 || got[0] != "c" || got[1] != "a" || got[2] != "b" {
		t.Fatalf("unexpected replace insert order %v", got)
	}
	if _, err := df.WithColumnAt(c, 5); err == nil {
		t.Fatal("expected position error")
	}
	dropped, err := inserted.DropMany("c", "b")
	if err != nil {
		t.Fatal(err)
	}
	if got := dropped.ColumnNames(); len(got) != 1 || got[0] != "a" {
		t.Fatalf("unexpected drop many %v", got)
	}
	prefixed, _ := inserted.WithColumn(series.NewInt64("tmp_x", []int64{1, 2, 3}))
	cleaned, err := prefixed.DropByPrefix("tmp_")
	if err != nil {
		t.Fatal(err)
	}
	if cleaned.HasCol("tmp_x") {
		t.Fatal("expected prefix drop")
	}
	reordered, err := inserted.ReorderColumns("b", "a")
	if err != nil {
		t.Fatal(err)
	}
	if got := reordered.ColumnNames(); len(got) != 3 || got[0] != "b" || got[1] != "a" || got[2] != "c" {
		t.Fatalf("unexpected reorder %v", got)
	}
	if _, err := inserted.ReorderColumns("a", "a"); err == nil {
		t.Fatal("expected duplicate reorder error")
	}
	selected, err := inserted.WithColumns("c", "a")
	if err != nil {
		t.Fatal(err)
	}
	if got := selected.ColumnNames(); len(got) != 2 || got[0] != "c" || got[1] != "a" {
		t.Fatalf("unexpected with columns %v", got)
	}
}

func TestDataFrameSortByMultiple(t *testing.T) {
	g := series.NewString("g", []string{"b", "a", "a", "b"})
	v := series.NewFloat64("v", []float64{2, 3, 1, 1})
	df, _ := dataframe.New(g, v)
	out, err := df.SortBy("g", "asc", "v", "desc")
	if err != nil {
		t.Fatal(err)
	}
	if out.MustCol("g").StringAt(0) != "a" || out.MustCol("v").RawFloats()[0] != 3 {
		t.Fatalf("unexpected first row %s %v", out.MustCol("g").StringAt(0), out.MustCol("v").RawFloats())
	}
	if out.MustCol("v").RawFloats()[2] != 2 || out.MustCol("v").RawFloats()[3] != 1 {
		t.Fatalf("unexpected sort order %v", out.MustCol("v").RawFloats())
	}
	if _, err := df.SortBy("g"); err == nil {
		t.Fatal("expected pair error")
	}
	if _, err := df.SortBy("g", "sideways"); err == nil {
		t.Fatal("expected direction error")
	}
	withNull := series.NewFloat64("n", []float64{2, math.NaN(), 1})
	ndf, _ := dataframe.New(withNull)
	sorted, err := ndf.SortBy("n", "asc")
	if err != nil {
		t.Fatal(err)
	}
	if sorted.MustCol("n").IsNull(0) || sorted.MustCol("n").IsNull(1) || !sorted.MustCol("n").IsNull(2) {
		t.Fatalf("expected nulls last, got %v", sorted.MustCol("n").RawFloats())
	}
	stable, err := df.SortBy("g", "asc")
	if err != nil {
		t.Fatal(err)
	}
	if stable.MustCol("v").RawFloats()[0] != 3 || stable.MustCol("v").RawFloats()[1] != 1 || stable.MustCol("v").RawFloats()[2] != 2 {
		t.Fatalf("expected stable sort, got %v", stable.MustCol("v").RawFloats())
	}
	must := df.MustSortBy("g", "asc", "v", "asc")
	if must.NRows() != 4 {
		t.Fatal("expected rows from MustSortBy")
	}
}

func TestDataFrameFillDropReplaceClip(t *testing.T) {
	x := series.NewFloat64("x", []float64{1, math.NaN(), 3})
	s := series.NewString("s", []string{"a", "", "c"})
	df, _ := dataframe.New(x)
	filled, err := df.FillNA(0)
	if err != nil {
		t.Fatal(err)
	}
	if filled.MustCol("x").IsNull(1) || filled.MustCol("x").RawFloats()[1] != 0 {
		t.Fatal("scalar fill failed")
	}
	s.Nulls()[1] = true
	df2, _ := dataframe.New(x, s)
	mapped, err := df2.FillNA(map[string]any{"x": 9, "s": "missing"})
	if err != nil {
		t.Fatal(err)
	}
	if mapped.MustCol("x").RawFloats()[1] != 9 || mapped.MustCol("s").RawStrings()[1] != "missing" {
		t.Fatal("mapped fill failed")
	}
	if _, err := df2.FillNA(map[string]any{"nope": 1}); err == nil {
		t.Fatal("expected unknown fill column error")
	}
	dropped, err := df2.DropNA("x")
	if err != nil {
		t.Fatal(err)
	}
	if dropped.NRows() != 2 {
		t.Fatalf("expected 2 rows after dropna, got %d", dropped.NRows())
	}
	if _, err := df2.DropNA("nope"); err == nil {
		t.Fatal("expected dropna unknown column error")
	}
	replaced, err := df.Replace(1.0, 100.0)
	if err != nil {
		t.Fatal(err)
	}
	if replaced.MustCol("x").RawFloats()[0] != 100 {
		t.Fatal("replace failed")
	}
	if _, err := df.Replace(1.0, 2.0, "s"); err == nil {
		t.Fatal("expected explicit replace type error")
	}
	clipped, err := df.Clip(2, 2.5)
	if err != nil {
		t.Fatal(err)
	}
	if clipped.MustCol("x").RawFloats()[0] != 2 || clipped.MustCol("x").RawFloats()[2] != 2.5 {
		t.Fatal("clip failed")
	}
	if _, err := df.Clip(3, 1); err == nil {
		t.Fatal("expected bounds error")
	}
	outliers := series.NewFloat64("o", []float64{1, 2, 3, 4, 100})
	odf, _ := dataframe.New(outliers)
	wins, err := odf.Winsorize(0.05, 0.95)
	if err != nil {
		t.Fatal(err)
	}
	if wins.MustCol("o").RawFloats()[4] >= 100 {
		t.Fatal("winsorize did not clip outlier")
	}
	if _, err := odf.Winsorize(0.9, 0.1); err == nil {
		t.Fatal("expected winsorize quantile error")
	}
}

func TestDataFrameApplyMapExprs(t *testing.T) {
	x := series.NewFloat64("x", []float64{1, 2, 3})
	y := series.NewFloat64("y", []float64{10, 20, 30})
	df, _ := dataframe.New(x, y)
	doubled, err := df.Apply(func(s *series.Series) (*series.Series, error) {
		return s.Map(func(v any) (any, error) { return v.(float64) * 2, nil })
	})
	if err != nil {
		t.Fatal(err)
	}
	if doubled.MustCol("x").RawFloats()[0] != 2 || doubled.MustCol("y").RawFloats()[2] != 60 {
		t.Fatal("apply failed")
	}
	mapped, err := df.Map(func(v any) (any, error) { return v.(float64) + 1, nil })
	if err != nil {
		t.Fatal(err)
	}
	if mapped.MustCol("x").RawFloats()[0] != 2 {
		t.Fatal("map failed")
	}
	colMapped, err := df.MapColumn("x", func(v any) (any, error) { return v.(float64) * 10, nil })
	if err != nil {
		t.Fatal(err)
	}
	if colMapped.MustCol("x").RawFloats()[1] != 20 || colMapped.MustCol("y").RawFloats()[1] != 20 {
		t.Fatal("map column failed")
	}
	withExpr, err := df.WithExpr("ratio", expr.Col("y").Div(expr.Col("x")))
	if err != nil {
		t.Fatal(err)
	}
	if withExpr.MustCol("ratio").RawFloats()[2] != 10 {
		t.Fatalf("unexpected ratio %v", withExpr.MustCol("ratio").RawFloats())
	}
	multi, err := df.WithExprs(map[string]*expr.Column{
		"sum": expr.Col("x").Add(expr.Col("y")),
		"sub": expr.Col("y").Sub(expr.Col("x")),
	})
	if err != nil {
		t.Fatal(err)
	}
	if multi.MustCol("sum").RawFloats()[2] != 33 || multi.MustCol("sub").RawFloats()[2] != 27 {
		t.Fatal("multi expr failed")
	}
	if _, err := df.WithExpr("", expr.Col("x")); err == nil {
		t.Fatal("expected empty expr name error")
	}
	if _, err := df.WithExpr("z", expr.Col("nope").Add(1)); err == nil {
		t.Fatal("expected missing expr column error")
	}
	if _, err := df.Map(nil); err == nil {
		t.Fatal("expected nil map error")
	}
}

func TestDataFrameDiscretizeExplodePivotMelt(t *testing.T) {
	x := series.NewFloat64("x", []float64{0, 2.5, 5, 7.5, 10})
	df, _ := dataframe.New(x)
	bins, err := df.Discretize("x", 2)
	if err != nil {
		t.Fatal(err)
	}
	if bins.Name() != "x_bin" || bins.DType() != series.Int64 {
		t.Fatalf("unexpected bins %s %s", bins.Name(), bins.DType())
	}
	if bins.RawInts()[0] != 0 || bins.RawInts()[4] != 1 {
		t.Fatalf("unexpected bins %v", bins.RawInts())
	}
	alias, err := df.Bin("x", 2)
	if err != nil || alias.Len() != 5 {
		t.Fatal("bin alias failed")
	}
	if _, err := df.Discretize("x", 0); err == nil {
		t.Fatal("expected bins error")
	}
	if _, err := df.Discretize("nope", 2); err == nil {
		t.Fatal("expected missing discretize error")
	}
	qbins, err := df.DiscretizeQuantile("x", 2)
	if err != nil {
		t.Fatal(err)
	}
	if qbins.RawInts()[0] != 0 || qbins.RawInts()[4] != 1 {
		t.Fatalf("unexpected quantile bins %v", qbins.RawInts())
	}
	nullX := series.NewFloat64("x", []float64{1, math.NaN(), 3})
	ndf, _ := dataframe.New(nullX)
	qn, err := ndf.DiscretizeQuantile("x", 2)
	if err != nil || !qn.IsNull(1) {
		t.Fatal("quantile bin null handling failed")
	}
	allNull, _ := dataframe.New(series.NewFloat64("x", []float64{math.NaN()}))
	an, err := allNull.Discretize("x", 2)
	if err != nil || !an.IsNull(0) {
		t.Fatal("all-null discretize failed")
	}
	s := series.NewString("tags", []string{"a,b", "c", "d,e,f"})
	label := series.NewInt64("i", []int64{1, 2, 3})
	edf, _ := dataframe.New(s, label)
	exploded, err := edf.Explode("tags", ",")
	if err != nil {
		t.Fatal(err)
	}
	if exploded.NRows() != 6 {
		t.Fatalf("expected 6 exploded rows, got %d", exploded.NRows())
	}
	if exploded.MustCol("i").RawInts()[1] != 1 || exploded.MustCol("i").RawInts()[5] != 3 {
		t.Fatalf("unexpected exploded labels %v", exploded.MustCol("i").RawInts())
	}
	if _, err := edf.Explode("i"); err == nil {
		t.Fatal("expected explode string type error")
	}
	idx := series.NewString("idx", []string{"r1", "r1", "r2", "r2"})
	col := series.NewString("col", []string{"a", "b", "a", "b"})
	val := series.NewFloat64("val", []float64{1, 2, 3, 4})
	pdf, _ := dataframe.New(idx, col, val)
	piv, err := pdf.Pivot("idx", "col", "val", "sum")
	if err != nil {
		t.Fatal(err)
	}
	if piv.NRows() != 2 || !piv.HasCol("a") || !piv.HasCol("b") {
		t.Fatalf("unexpected pivot %v", piv.ColumnNames())
	}
	if piv.MustCol("a").RawFloats()[0] != 1 || piv.MustCol("b").RawFloats()[1] != 4 {
		t.Fatalf("unexpected pivot values %v", piv.MustCol("a").RawFloats())
	}
	if _, err := pdf.Pivot("idx", "col", "val", "bogus"); err == nil {
		t.Fatal("expected pivot agg error")
	}
	melted, err := pdf.Melt([]string{"idx"}, []string{"val"}, "metric", "amount")
	if err != nil {
		t.Fatal(err)
	}
	if melted.NRows() != 4 || !melted.HasCol("metric") || !melted.HasCol("amount") {
		t.Fatalf("unexpected melt shape %d x %d", melted.NRows(), melted.NCols())
	}
	if melted.MustCol("amount").DType() != series.Float64 {
		t.Fatalf("unexpected melt value dtype %s", melted.MustCol("amount").DType())
	}
	if _, err := pdf.Melt([]string{"idx"}, nil, "metric", "metric"); err == nil {
		t.Fatal("expected melt name conflict")
	}
	if _, err := pdf.Melt([]string{"idx"}, []string{"idx"}, "metric", "amount"); err == nil {
		t.Fatal("expected melt id/value conflict")
	}
	must := pdf.MustMelt([]string{"idx"}, []string{"val"}, "k", "v")
	if must.NRows() != 4 {
		t.Fatal("must melt failed")
	}
}

func TestDataFrameWindowOps(t *testing.T) {
	x := series.NewFloat64("x", []float64{1, 2, 3, 4})
	df, _ := dataframe.New(x)
	shifted, err := df.Shift("x", 1)
	if err != nil {
		t.Fatal(err)
	}
	if !shifted.MustCol("x").IsNull(0) || shifted.MustCol("x").RawFloats()[1] != 1 {
		t.Fatal("shift failed")
	}
	withShift, err := df.WithShift("x", "lag", 1)
	if err != nil || withShift.MustCol("lag").RawFloats()[2] != 2 {
		t.Fatal("with shift failed")
	}
	diffed, err := df.Diff("x", 1)
	if err != nil {
		t.Fatal(err)
	}
	if !diffed.MustCol("x").IsNull(0) || diffed.MustCol("x").RawFloats()[2] != 1 {
		t.Fatal("diff failed")
	}
	withDiff, err := df.WithDiff("x", "d", 1)
	if err != nil || withDiff.MustCol("d").RawFloats()[3] != 1 {
		t.Fatal("with diff failed")
	}
	cum, err := df.CumSum("x")
	if err != nil {
		t.Fatal(err)
	}
	if cum.MustCol("x").RawFloats()[3] != 10 {
		t.Fatal("cumsum failed")
	}
	withCum, err := df.WithCumSum("x", "c")
	if err != nil || withCum.MustCol("c").RawFloats()[3] != 10 {
		t.Fatal("with cumsum failed")
	}
	rm, err := df.RollingMean("x", 2)
	if err != nil {
		t.Fatal(err)
	}
	if !rm.MustCol("x").IsNull(0) || rm.MustCol("x").RawFloats()[1] != 1.5 {
		t.Fatal("rolling mean failed")
	}
	if _, err := df.RollingStd("x", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := df.RollingMin("x", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := df.RollingMax("x", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := df.RollingSum("x", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := df.WithRollingMean("x", "m", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := df.WithRollingStd("x", "s", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := df.WithRollingMin("x", "mn", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := df.WithRollingMax("x", "mx", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := df.WithRollingSum("x", "sm", 2); err != nil {
		t.Fatal(err)
	}
	ranked, err := df.Rank("x", false)
	if err != nil {
		t.Fatal(err)
	}
	if ranked.MustCol("x").RawFloats()[0] != 4 {
		t.Fatal("rank failed")
	}
	pr, err := df.PercentRank("x", true)
	if err != nil || pr.MustCol("x").RawFloats()[3] != 1 {
		t.Fatal("percent rank failed")
	}
	if _, err := df.WithRank("x", "r", true); err != nil {
		t.Fatal(err)
	}
	if _, err := df.WithPercentRank("x", "pr", true); err != nil {
		t.Fatal(err)
	}
	if df.MustShift("x", 1).NRows() != 4 || df.MustDiff("x", 1).NRows() != 4 || df.MustCumSum("x").NRows() != 4 {
		t.Fatal("must window failed")
	}
}

func TestDataFrameSampleCastValidate(t *testing.T) {
	cat := series.NewString("cat", []string{"a", "a", "b", "b", "b"})
	x := series.NewFloat64("x", []float64{1, 2, 3, 4, 5})
	df, _ := dataframe.New(cat, x)
	if err := df.Validate(); err != nil {
		t.Fatal(err)
	}
	s1, err := df.Sample(3, 42)
	if err != nil || s1.NRows() != 3 {
		t.Fatalf("sample failed %d %v", s1.NRows(), err)
	}
	s2, _ := df.SampleWithSeed(3, 42)
	if s2.MustCol("x").RawFloats()[0] != s1.MustCol("x").RawFloats()[0] {
		t.Fatal("sample seed not deterministic")
	}
	if _, err := df.Sample(-1); err == nil {
		t.Fatal("expected negative sample error")
	}
	strat, err := df.StratifiedSample(2, "cat", 7)
	if err != nil {
		t.Fatal(err)
	}
	if strat.NRows() != 2 {
		t.Fatalf("expected 2 stratified rows, got %d", strat.NRows())
	}
	if _, err := df.StratifiedSample(2, "missing"); err == nil {
		t.Fatal("expected missing strata error")
	}
	casted, err := df.Cast("x", series.Int64)
	if err != nil || casted.MustCol("x").DType() != series.Int64 {
		t.Fatal("cast failed")
	}
	if _, err := df.Cast("missing", series.Int64); err == nil {
		t.Fatal("expected missing cast error")
	}
	castCols, err := df.CastColumns(map[string]series.DType{"x": series.String})
	if err != nil || castCols.MustCol("x").DType() != series.String {
		t.Fatal("cast columns failed")
	}
	if _, err := df.Cast("cat", series.Int64); err == nil {
		t.Fatal("expected cast string to int error")
	}
	vc, err := df.ValueCounts("cat")
	if err != nil || len(vc) != 2 || vc[0].Value != "b" || vc[0].Count != 3 {
		t.Fatalf("unexpected value counts %+v %v", vc, err)
	}
	if _, err := df.ValueCounts("nope"); err == nil {
		t.Fatal("expected value counts missing error")
	}
	var bad dataframe.DataFrame
	if err := bad.Validate(); err != nil {
		t.Fatalf("zero dataframe should validate: %v", err)
	}
	if bad2 := (*dataframe.DataFrame)(nil); true {
		if df2, err := bad2.Sample(1); err == nil || df2 != nil {
			t.Fatal("expected nil sample error")
		}
	}
}

func TestGroupByAdvanced(t *testing.T) {
	region := series.NewString("region", []string{"e", "e", "w", "w", "e"})
	cat := series.NewString("cat", []string{"a", "b", "a", "a", "a"})
	val := series.NewFloat64("val", []float64{10, 20, 5, 15, 30})
	df, _ := dataframe.New(region, cat, val)
	grouped := df.GroupBy("region", "cat").OrderBy("val", false)
	if len(grouped.Keys()) != 2 || grouped.Keys()[0] != "region" {
		t.Fatalf("unexpected keys %v", grouped.Keys())
	}
	out, err := grouped.Aggregate(agg.Sum("val").As("total"), agg.Mean("val").As("avg"), agg.CountDistinct("val"))
	if err != nil {
		t.Fatal(err)
	}
	if out.NRows() != 3 {
		t.Fatalf("expected 3 groups, got %d", out.NRows())
	}
	if out.MustCol("region").StringAt(0) != "e" || out.MustCol("cat").StringAt(0) != "a" {
		t.Fatalf("unexpected first group %s/%s", out.MustCol("region").StringAt(0), out.MustCol("cat").StringAt(0))
	}
	if out.MustCol("total").RawFloats()[0] != 40 || out.MustCol("total").RawFloats()[1] != 20 || out.MustCol("total").RawFloats()[2] != 20 {
		t.Fatalf("unexpected ordered groups %v", out.MustCol("total").RawFloats())
	}
	ungrouped := grouped.Ungroup()
	if ungrouped.NRows() != 5 || ungrouped == df {
		t.Fatal("ungroup failed")
	}
	rolling, err := df.RollingGroupBy(2, "region").Aggregate(agg.Sum("val").As("roll_sum"))
	if err != nil {
		t.Fatal(err)
	}
	if rolling.NRows() != 5 {
		t.Fatalf("expected 5 rolling rows, got %d", rolling.NRows())
	}
	if rolling.MustCol("roll_sum").RawFloats()[0] != 10 || rolling.MustCol("roll_sum").RawFloats()[2] != 50 || rolling.MustCol("roll_sum").RawFloats()[4] != 20 {
		t.Fatalf("unexpected rolling sums %v", rolling.MustCol("roll_sum").RawFloats())
	}
	if _, err := df.RollingGroupBy(0, "region").Aggregate(agg.Sum("val")); err == nil {
		t.Fatal("expected rolling window error")
	}
	applied, err := df.GroupBy("region").Apply(func(sub *dataframe.DataFrame) (*dataframe.DataFrame, error) {
		sum, err := sub.Aggregate(agg.Sum("val").As("group_sum"))
		if err != nil {
			return nil, err
		}
		return sum, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if applied.NRows() != 2 || !applied.HasCol("region") || !applied.HasCol("group_sum") {
		t.Fatalf("unexpected apply result %v", applied.ColumnNames())
	}
	if _, err := df.GroupBy("region").Apply(nil); err == nil {
		t.Fatal("expected nil apply error")
	}
	if _, err := df.GroupBy("missing").Aggregate(agg.Sum("val")); err == nil {
		t.Fatal("expected missing group key error")
	}
	if _, err := df.GroupBy("region", "region").Aggregate(agg.Sum("val")); err == nil {
		t.Fatal("expected duplicate key error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := df.GroupBy("region").AggregateContext(ctx, agg.Sum("val")); err == nil {
		t.Fatal("expected cancelled context error")
	}
	must := df.GroupBy("region").MustAggregate(agg.Sum("val"))
	if must.NRows() != 2 {
		t.Fatal("must aggregate failed")
	}
	if got := df.GroupBy("region").AggregateContextMust(context.Background(), agg.Sum("val")); got.NRows() != 2 {
		t.Fatal("context must aggregate failed")
	}
}
