package join_test

import (
	"testing"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/join"
	"github.com/tc4dy/godas/series"
)

func BenchmarkJoinInner(b *testing.B) {
	leftIDs := make([]int64, 10000)
	rightIDs := make([]int64, 10000)
	for i := range leftIDs {
		leftIDs[i] = int64(i)
		rightIDs[i] = int64(i + 5000)
	}
	left, _ := dataframe.New(series.NewInt64("id", leftIDs))
	right, _ := dataframe.New(series.NewInt64("id", rightIDs))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := join.Inner(left, right, "id")
		if err != nil {
			b.Fatal(err)
		}
		if out.NRows() != 5000 {
			b.Fatalf("expected 5000 rows, got %d", out.NRows())
		}
	}
}
