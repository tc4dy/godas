package pool_test

import (
	"testing"

	"github.com/tc4dy/godas/pool"
)

func TestInt64Pool(t *testing.T) {
	s := pool.GetInt64(8)
	if cap(s) < 8 || len(s) != 0 {
		t.Fatalf("unexpected int64 buffer cap=%d len=%d", cap(s), len(s))
	}
	s = append(s, 1, -2, 3)
	pool.PutInt64(s)
	again := pool.GetInt64(4)
	if cap(again) < 4 || len(again) != 0 {
		t.Fatalf("unexpected reused int64 buffer cap=%d len=%d", cap(again), len(again))
	}
	pool.PutInt64(nil)
	if got := pool.GetInt64(0); len(got) != 0 {
		t.Fatalf("expected empty slice, got %v", got)
	}
}
