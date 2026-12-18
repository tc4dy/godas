package dataframe_test

import (
	"math"
	"math/rand"
	"testing"

	"github.com/tc4dy/godas/agg"
	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/join"
	"github.com/tc4dy/godas/series"
)

func randomFrame(t *testing.T, seed int64, rows int) *dataframe.DataFrame {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	groups := make([]string, rows)
	vals := make([]float64, rows)
	ids := make([]int64, rows)
	for i := 0; i < rows; i++ {
		groups[i] = string(rune('a' + rng.Intn(5)))
		if rng.Intn(7) == 0 {
			vals[i] = math.NaN()
		} else {
			vals[i] = float64(rng.Intn(1000)) / 10.0
		}
		ids[i] = int64(i)
	}
	df, err := dataframe.New(
		series.NewInt64("id", ids),
		series.NewString("group", groups),
		series.NewFloat64("value", vals),
	)
	if err != nil {
		t.Fatal(err)
	}
	return df
}

func TestPropertySortPermutationAndIdempotence(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		df := randomFrame(t, seed, 120)
		sorted, err := df.SortBy("group", "asc", "value", "desc")
		if err != nil {
			t.Fatal(err)
		}
		if sorted.NRows() != df.NRows() {
			t.Fatalf("sort changed row count %d to %d", df.NRows(), sorted.NRows())
		}
		seen := make(map[int64]bool)
		for i := 0; i < sorted.NRows(); i++ {
			seen[sorted.MustCol("id").RawInts()[i]] = true
		}
		if len(seen) != df.NRows() {
			t.Fatal("sort lost or duplicated rows")
		}
		again, err := sorted.SortBy("group", "asc", "value", "desc")
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < sorted.NRows(); i++ {
			if sorted.MustCol("id").RawInts()[i] != again.MustCol("id").RawInts()[i] {
				t.Fatal("sort is not idempotent")
			}
		}
	}
}

func TestPropertyFilterPartitionAndFill(t *testing.T) {
	df := randomFrame(t, 99, 200)
	pred := expr.Col("value").Gte(50.0)
	yes, err := df.Filter(pred)
	if err != nil {
		t.Fatal(err)
	}
	no, err := df.Filter(expr.Not(pred))
	if err != nil {
		t.Fatal(err)
	}
	if yes.NRows()+no.NRows() != df.NRows() {
		t.Fatalf("filter partition lost rows: %d+%d != %d", yes.NRows(), no.NRows(), df.NRows())
	}
	filled, err := df.FillNA(0.0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < filled.NRows(); i++ {
		if filled.MustCol("value").IsNull(i) || math.IsNaN(filled.MustCol("value").RawFloats()[i]) {
			t.Fatal("fill left null values behind")
		}
	}
	noNulls, err := df.DropNA("value")
	if err != nil {
		t.Fatal(err)
	}
	if noNulls.NRows() > df.NRows() {
		t.Fatal("dropna returned more rows than input")
	}
	for i := 0; i < noNulls.NRows(); i++ {
		if noNulls.MustCol("value").IsNull(i) {
			t.Fatal("dropna kept a null value")
		}
	}
}

func TestPropertyGroupSumAndSemiAnti(t *testing.T) {
	df := randomFrame(t, 7, 300)
	sumAll := 0.0
	rawVals := df.MustCol("value").RawFloats()
	for i, v := range rawVals {
		if !df.MustCol("value").IsNull(i) && !math.IsNaN(v) {
			sumAll += v
		}
	}
	out, err := df.GroupBy("group").Aggregate(agg.Sum("value"))
	if err != nil {
		t.Fatal(err)
	}
	groupTotal := 0.0
	for i := 0; i < out.NRows(); i++ {
		v, ok := out.MustCol("sum_value").GetFloat64(i)
		if ok {
			groupTotal += v
		}
	}
	if math.Abs(groupTotal-sumAll) > 1e-6 {
		t.Fatalf("group sums %v != total %v", groupTotal, sumAll)
	}

	right := randomFrame(t, 42, 80)
	semi, err := join.LeftSemi(df, right, "id")
	if err != nil {
		t.Fatal(err)
	}
	anti, err := join.LeftAnti(df, right, "id")
	if err != nil {
		t.Fatal(err)
	}
	if semi.NRows()+anti.NRows() != df.NRows() {
		t.Fatalf("semi and anti do not partition left: %d+%d != %d", semi.NRows(), anti.NRows(), df.NRows())
	}
}

func TestPropertyRollingLengthAndBounds(t *testing.T) {
	df := randomFrame(t, 123, 150)
	for _, w := range []int{1, 2, 5, 10} {
		rm, err := df.RollingMean("value", w)
		if err != nil {
			t.Fatal(err)
		}
		if rm.NRows() != df.NRows() {
			t.Fatalf("rolling mean changed rows for window %d", w)
		}
		clip, err := df.Clip(10, 90)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < clip.NRows(); i++ {
			col := clip.MustCol("value")
			if col.IsNull(i) {
				continue
			}
			v := col.RawFloats()[i]
			if v < 10 || v > 90 {
				t.Fatalf("clip left value %v outside bounds", v)
			}
		}
	}
}
