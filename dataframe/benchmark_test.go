package dataframe_test

import (
	"testing"

	"github.com/tc4dy/godas/agg"
	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/series"
)

func benchFrame(b *testing.B, rows int) *dataframe.DataFrame {
	b.Helper()
	keys := make([]string, rows)
	groups := make([]string, rows)
	vals := make([]float64, rows)
	for i := 0; i < rows; i++ {
		keys[i] = "key"
		if i%2 == 0 {
			groups[i] = "a"
		} else {
			groups[i] = "b"
		}
		vals[i] = float64(i%97) + 0.5
	}
	df, err := dataframe.New(
		series.NewString("key", keys),
		series.NewString("group", groups),
		series.NewFloat64("value", vals),
	)
	if err != nil {
		b.Fatal(err)
	}
	return df
}

func BenchmarkDataFrameGroupByAggregate(b *testing.B) {
	df := benchFrame(b, 20000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := df.GroupBy("group").Aggregate(agg.Sum("value"), agg.Mean("value"), agg.Count("value")); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDataFrameFilterSort(b *testing.B) {
	df := benchFrame(b, 20000)
	pred := expr.Col("value").Gt(20.0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		filtered, err := df.Filter(pred)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := filtered.SortBy("value", "desc", "key", "asc"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDataFrameWithExpr(b *testing.B) {
	df := benchFrame(b, 20000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := df.WithExpr("scaled", expr.Col("value").Mul(2.0).Add(1.0)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDataFrameRollingMean(b *testing.B) {
	df := benchFrame(b, 20000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := df.RollingMean("value", 10); err != nil {
			b.Fatal(err)
		}
	}
}
