package series_test

import (
	"math"
	"testing"
	"time"

	"github.com/tc4dy/godas/series"
)

func TestTimeSeries(t *testing.T) {
	base := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	s := series.NewTime("ts", []time.Time{base, base.Add(time.Hour)})
	if s.DType() != series.Time {
		t.Fatalf("expected time dtype, got %s", s.DType())
	}
	got, ok := s.GetTime(0)
	if !ok || !got.Equal(base) {
		t.Fatalf("unexpected time %v %v", got, ok)
	}
	if str, _ := s.GetString(0); str == "" {
		t.Fatal("expected formatted time")
	}
	cast, err := series.NewString("x", []string{base.Format(time.RFC3339Nano)}).Cast(series.Time)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cast.GetTime(0); !ok {
		t.Fatal("cast string to time failed")
	}
}

func TestCoerceAndFromValues(t *testing.T) {
	if v, err := series.Coerce(series.Int64, 4.0); err != nil || v.(int64) != 4 {
		t.Fatalf("unexpected coerce %v %v", v, err)
	}
	if _, err := series.Coerce(series.Int64, 4.5); err == nil {
		t.Fatal("expected error for non-integer")
	}
	if _, err := series.Coerce(series.Float64, "x"); err == nil {
		t.Fatal("expected error for bad float")
	}
	if _, err := series.Coerce(series.Time, "not-atime"); err == nil {
		t.Fatal("expected bad time error")
	}
	s, err := series.FromValues("v", []any{1, nil, 3.5})
	if err != nil {
		t.Fatal(err)
	}
	if s.DType() != series.Float64 || !s.IsNull(1) || s.Len() != 3 {
		t.Fatalf("unexpected mixed numeric series")
	}
	sb, err := series.FromValues("b", []any{true, nil, false})
	if err != nil || sb.DType() != series.Bool || !sb.IsNull(1) {
		t.Fatalf("unexpected bool series %v %v", sb, err)
	}
	empty, err := series.FromValues("e", []any{nil, nil})
	if err != nil || empty.DType() != series.String || !empty.IsNull(0) {
		t.Fatalf("unexpected null series %v %v", empty, err)
	}
}

func TestSeriesTransforms(t *testing.T) {
	s := series.NewFloat64("x", []float64{1, 2, math.NaN(), 4})
	filled, err := s.FillNull(0)
	if err != nil {
		t.Fatal(err)
	}
	if filled.IsNull(2) || filled.RawFloats()[2] != 0 {
		t.Fatal("fill null failed")
	}
	replaced, err := s.Replace(2.0, 20.0)
	if err != nil {
		t.Fatal(err)
	}
	if replaced.RawFloats()[1] != 20 {
		t.Fatal("replace failed")
	}
	clipped, err := s.Clip(1, 3)
	if err != nil {
		t.Fatal(err)
	}
	if clipped.RawFloats()[3] != 3 || clipped.RawFloats()[0] != 1 || !clipped.IsNull(2) {
		t.Fatal("clip failed")
	}
	if _, err := s.Clip(3, 1); err == nil {
		t.Fatal("expected clip bounds error")
	}
	mapped, err := s.Map(func(v any) (any, error) {
		f := v.(float64)
		return f * 2, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if mapped.RawFloats()[0] != 2 || !mapped.IsNull(2) {
		t.Fatal("map failed")
	}
	u := series.NewString("s", []string{"a", "b", "a"})
	if len(u.Unique()) != 2 {
		t.Fatal("unique failed")
	}
	if series.NewFloat64("m", []float64{1, 2, 3, math.NaN()}).Mean() != 2 {
		t.Fatal("mean failed")
	}
	if series.NewFloat64("m", []float64{1, 2, 3}).Sum() != 6 {
		t.Fatal("sum failed")
	}
	if series.NewFloat64("m", []float64{1, 2, 3}).Min() != 1 || series.NewFloat64("m", []float64{1, 2, 3}).Max() != 3 {
		t.Fatal("min/max failed")
	}
}

func TestSeriesWindows(t *testing.T) {
	s := series.NewFloat64("x", []float64{1, 2, 3, 4})
	shifted := s.Shift(1)
	if !shifted.IsNull(0) || shifted.RawFloats()[1] != 1 {
		t.Fatal("shift failed")
	}
	d, err := s.Diff(1)
	if err != nil {
		t.Fatal(err)
	}
	if !d.IsNull(0) || d.RawFloats()[1] != 1 {
		t.Fatal("diff failed")
	}
	cs, err := s.CumSum()
	if err != nil {
		t.Fatal(err)
	}
	if cs.RawFloats()[3] != 10 {
		t.Fatal("cumsum failed")
	}
	rm, err := s.RollingMean(2)
	if err != nil {
		t.Fatal(err)
	}
	if !rm.IsNull(0) || rm.RawFloats()[1] != 1.5 || rm.RawFloats()[3] != 3.5 {
		t.Fatal("rolling mean failed")
	}
	rs, _ := s.RollingSum(2)
	if rs.RawFloats()[2] != 5 {
		t.Fatal("rolling sum failed")
	}
	rst, _ := s.RollingStd(2)
	if math.Abs(rst.RawFloats()[1]-math.Sqrt(0.5)) > 1e-9 {
		t.Fatal("rolling std failed")
	}
	rmin, _ := s.RollingMin(2)
	rmax, _ := s.RollingMax(2)
	if rmin.RawFloats()[2] != 2 || rmax.RawFloats()[2] != 3 {
		t.Fatal("rolling min/max failed")
	}
	if _, err := s.RollingMean(0); err == nil {
		t.Fatal("expected window error")
	}
	ranks := s.Rank(false)
	if ranks.RawFloats()[0] != 4 || ranks.RawFloats()[3] != 1 {
		t.Fatalf("unexpected ranks %v", ranks.RawFloats())
	}
	pr := s.PercentRank(true)
	if pr.RawFloats()[0] <= 0 || pr.RawFloats()[3] != 1 {
		t.Fatalf("unexpected percent rank %v", pr.RawFloats())
	}
}

func TestSeriesCompareAndNulls(t *testing.T) {
	a := series.NewFloat64("a", []float64{1, 2, 3})
	b := series.NewString("b", []string{"a", "b"})
	if a.Compare(0, 1) >= 0 {
		t.Fatal("compare failed")
	}
	if b.Compare(0, 1) >= 0 {
		t.Fatal("string compare failed")
	}
	_ = a
}
