package expr_test

import (
	"strings"
	"testing"
	"time"

	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/series"
)

func evalExpr(t *testing.T, e expr.Expr, cols map[string]*series.Series, n int) []bool {
	t.Helper()
	mask, err := e.Eval(cols, n)
	if err != nil {
		t.Fatal(err)
	}
	return mask
}

func TestStringExprFuncs(t *testing.T) {
	s := series.NewString("name", []string{"Alice", "Bob", "charlie", "Alice"})
	cols := map[string]*series.Series{"name": s}
	mask := evalExpr(t, expr.Col("name").Contains("li"), cols, 4)
	if mask[0] != true || mask[1] != false || mask[2] != true {
		t.Fatalf("unexpected contains mask %v", mask)
	}
	mask = evalExpr(t, expr.Col("name").StartsWith("A"), cols, 4)
	if !mask[0] || mask[1] || !mask[3] {
		t.Fatalf("unexpected startswith mask %v", mask)
	}
	mask = evalExpr(t, expr.Col("name").EndsWith("e"), cols, 4)
	if !mask[0] || mask[2] != true || mask[3] != true {
		t.Fatalf("unexpected endswith mask %v", mask)
	}
	mask = evalExpr(t, expr.Col("name").Matches(`^A[a-z]+$`), cols, 4)
	if !mask[0] || mask[1] || mask[2] || !mask[3] {
		t.Fatalf("unexpected regex mask %v", mask)
	}
	lower := expr.Col("name").Lower()
	got, err := lower.EvalValue(cols, 4)
	if err != nil {
		t.Fatal(err)
	}
	if got.RawStrings()[0] != "alice" {
		t.Fatal("lower failed")
	}
	upper, err := expr.Col("name").Upper().EvalValue(cols, 4)
	if err != nil || upper.RawStrings()[0] != "ALICE" {
		t.Fatal("upper failed")
	}
	trimmed, err := expr.Col("name").Trim().EvalValue(cols, 4)
	if err != nil || trimmed.RawStrings()[1] != "Bob" {
		t.Fatal("trim failed")
	}
	length, err := expr.Col("name").Len().EvalValue(cols, 4)
	if err != nil || length.RawInts()[0] != 5 {
		t.Fatalf("len failed %v %v", length, err)
	}
	sub, err := expr.Col("name").Substr(1, 3).EvalValue(cols, 4)
	if err != nil || sub.RawStrings()[0] != "lic" {
		t.Fatalf("substr failed %v", sub.StringAt(0))
	}
	concat, err := expr.Col("name").Concat("!").EvalValue(cols, 4)
	if err != nil || concat.RawStrings()[0] != "Alice!" {
		t.Fatal("concat failed")
	}
}

func TestNumericMathAndWhen(t *testing.T) {
	x := series.NewFloat64("x", []float64{1, 4, 9, 16})
	cols := map[string]*series.Series{"x": x}
	add, err := expr.Col("x").Add(1).EvalValue(cols, 4)
	if err != nil || add.RawFloats()[0] != 2 {
		t.Fatal("add failed")
	}
	sqrt, err := expr.Col("x").Sqrt().EvalValue(cols, 4)
	if err != nil || sqrt.RawFloats()[3] != 4 {
		t.Fatal("sqrt failed")
	}
	round, err := expr.Col("x").Div(3).Round(2).EvalValue(cols, 4)
	if err != nil || round.RawFloats()[1] != 1.33 {
		t.Fatalf("round failed %v", round.RawFloats())
	}
	when := expr.When(expr.Col("x").Gt(5), expr.Col("x").Mul(2)).Else("small")
	vals, err := when.EvalValue(cols, 4)
	if err != nil {
		t.Fatal(err)
	}
	if vals.StringAt(0) != "small" || vals.StringAt(3) != "32" {
		t.Fatalf("when failed %v %v", vals.StringAt(0), vals.StringAt(3))
	}
}

func TestDateAndNullAndIn(t *testing.T) {
	base := time.Date(2024, 3, 15, 10, 20, 30, 0, time.UTC)
	ts := series.NewTime("ts", []time.Time{base, base.Add(48 * time.Hour), base})
	cols := map[string]*series.Series{"ts": ts}
	yr, err := expr.Col("ts").Year().EvalValue(cols, 3)
	if err != nil || yr.RawInts()[0] != 2024 {
		t.Fatal("year failed")
	}
	mo, _ := expr.Col("ts").Month().EvalValue(cols, 3)
	if mo.RawInts()[0] != 3 {
		t.Fatal("month failed")
	}
	day, _ := expr.Col("ts").Day().EvalValue(cols, 3)
	if day.RawInts()[0] != 15 || day.RawInts()[1] != 17 {
		t.Fatal("day failed")
	}
	hr, _ := expr.Col("ts").Hour().EvalValue(cols, 3)
	minute, _ := expr.Col("ts").Minute().EvalValue(cols, 3)
	second, _ := expr.Col("ts").Second().EvalValue(cols, 3)
	if hr.RawInts()[0] != 10 || minute.RawInts()[0] != 20 || second.RawInts()[0] != 30 {
		t.Fatal("time parts failed")
	}
	dow, _ := expr.Col("ts").DayOfWeek().EvalValue(cols, 3)
	if dow.Len() != 3 {
		t.Fatal("dow failed")
	}
	ns := series.NewFloat64("n", []float64{1, 2, 3})
	ncols := map[string]*series.Series{"n": ns}
	between := evalExpr(t, expr.Col("n").Between(1, 2), ncols, 3)
	if !between[0] || !between[1] || between[2] {
		t.Fatalf("between failed %v", between)
	}
	in := evalExpr(t, expr.Col("n").In(1, 3), ncols, 3)
	if !in[0] || in[1] || !in[2] {
		t.Fatalf("in failed %v", in)
	}
	strs := series.NewString("s", []string{"a", "b", "c"})
	scols := map[string]*series.Series{"s": strs}
	inS := evalExpr(t, expr.Col("s").In("a", "c"), scols, 3)
	if !inS[0] || inS[1] || !inS[2] {
		t.Fatalf("string in failed %v", inS)
	}
	nsNull := series.NewFloat64("n", []float64{1, 0, 3})
	nsNull.Nulls()[1] = true
	ncols["n"] = nsNull
	if evalExpr(t, expr.Col("n").IsNull(), ncols, 3)[1] != true {
		t.Fatal("isnull failed")
	}
	if evalExpr(t, expr.Col("n").IsNotNull(), ncols, 3)[0] != true {
		t.Fatal("isnotnull failed")
	}
	andMask := evalExpr(t, expr.And(expr.Col("n").Gt(0), expr.Col("n").Lt(3)), ncols, 3)
	if !andMask[0] || andMask[1] || andMask[2] {
		t.Fatalf("and failed %v", andMask)
	}
	orMask := evalExpr(t, expr.Or(expr.Col("n").Lt(2), expr.Col("n").Eq(3)), ncols, 3)
	if !orMask[0] || orMask[1] || !orMask[2] {
		t.Fatalf("or failed %v", orMask)
	}
	notMask := evalExpr(t, expr.Not(expr.Col("n").IsNull()), ncols, 3)
	if !notMask[0] || notMask[1] || !notMask[2] {
		t.Fatalf("not failed %v", notMask)
	}
	cast, err := expr.Col("s").Cast(series.String).EvalValue(scols, 3)
	if err != nil || cast.DType() != series.String {
		t.Fatal("cast failed")
	}
	filled, err := expr.Col("n").Fill(0).EvalValue(ncols, 3)
	if err != nil || filled.RawFloats()[1] != 0 {
		t.Fatal("fill failed")
	}
	rep, err := expr.Col("s").Replace("b", "B").EvalValue(scols, 3)
	if err != nil || rep.RawStrings()[1] != "B" {
		t.Fatal("replace failed")
	}
	neg, err := expr.Col("n").Neg().Abs().EvalValue(ncols, 3)
	if err != nil || neg.RawFloats()[0] != 1 {
		t.Fatal("neg/abs failed")
	}
	fl, _ := expr.Col("n").Floor().EvalValue(ncols, 3)
	ce, _ := expr.Col("n").Ceil().EvalValue(ncols, 3)
	lg, _ := expr.Col("n").Log().EvalValue(ncols, 3)
	l10, _ := expr.Col("n").Log10().EvalValue(ncols, 3)
	ex, _ := expr.Col("n").Exp().EvalValue(ncols, 3)
	md, _ := expr.Col("n").Mod(2).EvalValue(ncols, 3)
	pw, _ := expr.Col("n").Pow(2).EvalValue(ncols, 3)
	sub, _ := expr.Col("n").Sub(1).EvalValue(ncols, 3)
	if fl.Len() != 3 || ce.Len() != 3 || lg.Len() != 3 || l10.Len() != 3 || ex.Len() != 3 || md.Len() != 3 || pw.Len() != 3 || sub.Len() != 3 {
		t.Fatal("math ops failed")
	}
	if !strings.Contains(expr.Col("s").String(), "s") {
		t.Fatal("string repr failed")
	}
	badRegex := expr.Col("s").Matches("[")
	if _, err := badRegex.Eval(scols, 3); err == nil {
		t.Fatal("expected regex error")
	}
	cse1 := expr.And(expr.Col("n").Gt(0), expr.Col("n").Gt(0))
	if _, err := cse1.Eval(ncols, 3); err != nil {
		t.Fatal(err)
	}
}
