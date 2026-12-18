package join_test

import (
	"math"
	"testing"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/join"
	"github.com/tc4dy/godas/series"
)

func dfFromCols(cols ...*series.Series) *dataframe.DataFrame {
	df, err := dataframe.New(cols...)
	if err != nil {
		panic(err)
	}
	return df
}

func TestJoinMultiKey(t *testing.T) {
	left := dfFromCols(
		series.NewInt64("a", []int64{1, 1, 2}),
		series.NewString("b", []string{"x", "y", "x"}),
		series.NewString("lv", []string{"l1", "l2", "l3"}),
	)
	right := dfFromCols(
		series.NewInt64("a", []int64{1, 1, 3}),
		series.NewString("b", []string{"x", "z", "x"}),
		series.NewString("rv", []string{"r1", "r2", "r3"}),
	)
	out, err := join.Inner(left, right, "a", "b")
	if err != nil {
		t.Fatal(err)
	}
	if out.NRows() != 1 {
		t.Fatalf("expected 1 row, got %d", out.NRows())
	}
	if out.MustCol("lv").StringAt(0) != "l1" || out.MustCol("rv").StringAt(0) != "r1" {
		t.Fatalf("unexpected row %v %v", out.MustCol("lv").RawStrings(), out.MustCol("rv").RawStrings())
	}
	if out.MustCol("a").DType() != series.Int64 || out.MustCol("b").DType() != series.String {
		t.Fatal("key dtype must be preserved")
	}
	if _, err := join.Inner(left, right, "a", "missing"); err == nil {
		t.Fatal("expected missing key error")
	}
}

func TestJoinNullKeysNeverMatch(t *testing.T) {
	left := dfFromCols(
		series.NewInt64("id", []int64{1, 2, 3}),
		series.NewString("l", []string{"a", "b", "c"}),
	)
	left.MustCol("id").Nulls()[1] = true
	right := dfFromCols(
		series.NewInt64("id", []int64{1, 2}),
		series.NewString("r", []string{"x", "y"}),
	)
	right.MustCol("id").Nulls()[1] = true
	inner, err := join.Inner(left, right, "id")
	if err != nil {
		t.Fatal(err)
	}
	if inner.NRows() != 1 || inner.MustCol("l").StringAt(0) != "a" {
		t.Fatalf("unexpected inner rows %d", inner.NRows())
	}
	leftOut, err := join.Left(left, right, "id")
	if err != nil {
		t.Fatal(err)
	}
	if leftOut.NRows() != 3 {
		t.Fatalf("expected 3 left rows, got %d", leftOut.NRows())
	}
	if !leftOut.MustCol("r").IsNull(1) || !leftOut.MustCol("r").IsNull(2) {
		t.Fatal("unmatched right values must be null")
	}
	full, err := join.Full(left, right, "id")
	if err != nil {
		t.Fatal(err)
	}
	if full.NRows() != 4 {
		t.Fatalf("expected 4 full rows, got %d", full.NRows())
	}
	if !full.MustCol("l").IsNull(3) || full.MustCol("r").StringAt(3) != "y" {
		t.Fatal("right-only row must have null left cols and right values")
	}
}

func TestJoinFullOuterAndRightCoalesce(t *testing.T) {
	left := dfFromCols(
		series.NewString("id", []string{"a", "b", "c"}),
		series.NewString("l", []string{"l1", "l2", "l3"}),
	)
	right := dfFromCols(
		series.NewString("id", []string{"b", "d", "e"}),
		series.NewString("r", []string{"r1", "r2", "r3"}),
	)
	full, err := join.Full(left, right, "id")
	if err != nil {
		t.Fatal(err)
	}
	if full.NRows() != 5 {
		t.Fatalf("expected 5 rows, got %d", full.NRows())
	}
	gotIDs := full.MustCol("id").RawStrings()
	wantIDs := []string{"a", "b", "c", "d", "e"}
	for i := range wantIDs {
		if gotIDs[i] != wantIDs[i] {
			t.Fatalf("unexpected full ids %v", gotIDs)
		}
	}
	if full.MustCol("l").IsNull(0) || !full.MustCol("l").IsNull(3) || full.MustCol("r").StringAt(3) != "r2" {
		t.Fatal("unexpected null pattern in full join")
	}
	rightOut, err := join.Right(left, right, "id")
	if err != nil {
		t.Fatal(err)
	}
	if rightOut.NRows() != 3 {
		t.Fatalf("expected 3 right rows, got %d", rightOut.NRows())
	}
	if rightOut.MustCol("id").StringAt(1) != "d" || !rightOut.MustCol("l").IsNull(1) {
		t.Fatalf("expected coalesced right key, got %v", rightOut.MustCol("id").RawStrings())
	}
}

func TestJoinMixedNumericKeys(t *testing.T) {
	left := dfFromCols(
		series.NewInt64("k", []int64{1, 2, 3}),
		series.NewString("l", []string{"a", "b", "c"}),
	)
	right := dfFromCols(
		series.NewFloat64("k", []float64{1.0, 2.5, 3.0}),
		series.NewString("r", []string{"x", "y", "z"}),
	)
	inner, err := join.Inner(left, right, "k")
	if err != nil {
		t.Fatal(err)
	}
	if inner.NRows() != 2 {
		t.Fatalf("expected 2 rows, got %d", inner.NRows())
	}
	if inner.MustCol("r").StringAt(0) != "x" || inner.MustCol("r").StringAt(1) != "z" {
		t.Fatalf("unexpected mixed rows %v", inner.MustCol("r").RawStrings())
	}
	full, err := join.Full(left, right, "k")
	if err != nil {
		t.Fatal(err)
	}
	if full.NRows() != 4 {
		t.Fatalf("expected 4 full rows, got %d", full.NRows())
	}
	keys := full.MustCol("k")
	if keys.DType() != series.Float64 {
		t.Fatalf("expected widened float key, got %s", keys.DType())
	}
	vals := keys.RawFloats()
	if vals[0] != 1 || vals[1] != 2 || vals[2] != 3 || vals[3] != 2.5 {
		t.Fatalf("unexpected widened keys %v", vals)
	}
	if !full.MustCol("l").IsNull(3) {
		t.Fatal("right-only widened row must have null left values")
	}
	bad := dfFromCols(series.NewString("k", []string{"1"}))
	if _, err := join.Inner(left, bad, "k"); err == nil {
		t.Fatal("expected type mismatch error")
	}
}

func TestJoinCrossSemiAnti(t *testing.T) {
	left := dfFromCols(
		series.NewInt64("id", []int64{1, 2, 3}),
		series.NewString("l", []string{"a", "b", "c"}),
	)
	right := dfFromCols(
		series.NewInt64("id", []int64{2, 3, 4}),
		series.NewInt64("rk", []int64{9, 8, 7}),
	)
	cross, err := join.Cross(left, right)
	if err != nil {
		t.Fatal(err)
	}
	if cross.NRows() != 9 || cross.NCols() != 4 {
		t.Fatalf("expected 9x4 cross, got %dx%d", cross.NRows(), cross.NCols())
	}
	if cross.MustCol("id_right").RawInts()[0] != 2 {
		t.Fatalf("unexpected cross right key %v", cross.MustCol("id_right").RawInts())
	}
	semi, err := join.LeftSemi(left, right, "id")
	if err != nil {
		t.Fatal(err)
	}
	if semi.NRows() != 2 || semi.MustCol("id").RawInts()[0] != 2 || semi.MustCol("id").RawInts()[1] != 3 {
		t.Fatalf("unexpected semi rows %v", semi.MustCol("id").RawInts())
	}
	anti, err := join.LeftAnti(left, right, "id")
	if err != nil {
		t.Fatal(err)
	}
	if anti.NRows() != 1 || anti.MustCol("id").RawInts()[0] != 1 {
		t.Fatalf("unexpected anti rows %v", anti.MustCol("id").RawInts())
	}
	if _, err := join.Run(left, right, join.Options{How: join.CrossJoin, On: []string{"id"}}); err == nil {
		t.Fatal("expected cross with keys error")
	}
	if _, err := join.Run(left, right, join.Options{How: "left_outer_bogus"}); err == nil {
		t.Fatal("expected invalid join type error")
	}
	if _, err := join.Inner(left, right); err == nil {
		t.Fatal("expected missing keys error")
	}
}

func TestJoinConditions(t *testing.T) {
	left := dfFromCols(
		series.NewString("item", []string{"a", "b", "c"}),
		series.NewFloat64("price", []float64{5, 15, 25}),
	)
	right := dfFromCols(
		series.NewString("tier", []string{"low", "high"}),
		series.NewFloat64("limit", []float64{10, 20}),
	)
	out, err := join.Run(left, right, join.Options{
		Conditions: []expr.Expr{join.LeftCol("price").Gt(join.RightCol("limit"))},
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.NRows() != 3 {
		t.Fatalf("expected 3 condition rows, got %d", out.NRows())
	}
	if out.MustCol("item").StringAt(0) != "b" || out.MustCol("tier").StringAt(0) != "low" {
		t.Fatalf("unexpected first match %v %v", out.MustCol("item").RawStrings(), out.MustCol("tier").RawStrings())
	}
	if out.MustCol("item").StringAt(2) != "c" || out.MustCol("tier").StringAt(2) != "high" {
		t.Fatal("unexpected largest match")
	}
	low, err := join.Run(left, right, join.Options{
		Conditions: []expr.Expr{join.L("price").Lt(join.R("limit"))},
	})
	if err != nil {
		t.Fatal(err)
	}
	if low.NRows() != 3 {
		t.Fatalf("expected 3 less-than rows, got %d", low.NRows())
	}
	if _, err := join.Run(left, right, join.Options{
		Conditions: []expr.Expr{nil},
	}); err == nil {
		t.Fatal("expected nil condition error")
	}
}

func TestJoinUnionAndSuffix(t *testing.T) {
	a := dfFromCols(series.NewInt64("id", []int64{1, 2}), series.NewString("v", []string{"a", "b"}))
	b := dfFromCols(series.NewInt64("id", []int64{3}), series.NewString("v", []string{"c"}))
	u, err := join.Union(a, b)
	if err != nil {
		t.Fatal(err)
	}
	if u.NRows() != 3 || u.MustCol("v").StringAt(2) != "c" {
		t.Fatalf("unexpected union rows %d", u.NRows())
	}
	cat, err := join.Concat(a, b)
	if err != nil || cat.NRows() != 3 {
		t.Fatal("concat failed")
	}
	all, err := join.UnionAll(a, b, a)
	if err != nil || all.NRows() != 5 {
		t.Fatal("union all failed")
	}
	if _, err := join.UnionAll(); err == nil {
		t.Fatal("expected empty union error")
	}
	if _, err := join.UnionAll(a, nil); err == nil {
		t.Fatal("expected nil union error")
	}
	if _, err := join.Union(nil, b); err == nil {
		t.Fatal("expected nil left union error")
	}
	mismatch := dfFromCols(series.NewString("v", []string{"x"}))
	if _, err := join.Union(a, mismatch); err == nil {
		t.Fatal("expected union schema error")
	}

	left := dfFromCols(series.NewInt64("id", []int64{1}), series.NewString("name", []string{"l"}))
	right := dfFromCols(series.NewInt64("id", []int64{1}), series.NewString("name", []string{"r"}))
	merged, err := join.MergeWithOptions(left, right, join.Options{On: []string{"id"}, Suffix: "_extra"})
	if err != nil {
		t.Fatal(err)
	}
	if !merged.HasCol("name") || !merged.HasCol("name_extra") {
		t.Fatalf("unexpected suffixed columns %v", merged.ColumnNames())
	}
	if merged.MustCol("name_extra").StringAt(0) != "r" {
		t.Fatal("unexpected right column value")
	}
	collidingLeft := dfFromCols(series.NewInt64("id", []int64{1}), series.NewString("name", []string{"l"}), series.NewString("name_extra", []string{"x"}))
	if _, err := join.MergeWithOptions(collidingLeft, right, join.Options{On: []string{"id"}, Suffix: "_extra"}); err == nil {
		t.Fatal("expected suffix collision error")
	}
	if _, err := join.MergeWithOptions(collidingLeft, right, join.Options{On: []string{"id"}, Suffix: "_alt"}); err != nil {
		t.Fatalf("alternate suffix should avoid collision: %v", err)
	}
	if _, err := join.Merge(left, right, "id"); err != nil {
		t.Fatal(err)
	}
	if _, err := join.Run(nil, right, join.Options{How: join.InnerJoin, On: []string{"id"}}); err == nil {
		t.Fatal("expected nil left error")
	}
	if _, err := join.Run(left, nil, join.Options{How: join.InnerJoin, On: []string{"id"}}); err == nil {
		t.Fatal("expected nil right error")
	}
	if _, err := join.Merge(left, right, "nope"); err == nil {
		t.Fatal("expected missing merge key error")
	}
}

func TestJoinNumericFloatEdge(t *testing.T) {
	left := dfFromCols(
		series.NewFloat64("x", []float64{0, math.Copysign(0, -1), math.NaN()}),
		series.NewInt64("li", []int64{1, 2, 3}),
	)
	left.MustCol("x").Nulls()[2] = true
	right := dfFromCols(
		series.NewFloat64("x", []float64{0}),
		series.NewInt64("ri", []int64{9}),
	)
	out, err := join.Inner(left, right, "x")
	if err != nil {
		t.Fatal(err)
	}
	if out.NRows() != 2 {
		t.Fatalf("expected +0 and -0 to match, got %d rows", out.NRows())
	}
}
