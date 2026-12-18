package expr

import (
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tc4dy/godas/series"
)

type valueNode interface {
	eval(c *evalCtx) (*series.Series, error)
	repr() string
}

type Column struct {
	node valueNode
}

type ColExpr = Column

func Col(name string) *Column {
	return &Column{node: &colNode{name: name}}
}

func (c *Column) String() string {
	if c == nil || c.node == nil {
		return ""
	}
	return c.node.repr()
}

func (c *Column) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(c, cols, n)
}

func (c *Column) evalBool(ctx *evalCtx) ([]bool, error) {
	cn, ok := c.node.(*colNode)
	if !ok {
		return nil, fmt.Errorf("godas: expression %s is not a boolean column", c.node.repr())
	}
	s, err := columnSeries(ctx, cn.name)
	if err != nil {
		return nil, err
	}
	if s.DType() != series.Bool {
		return nil, fmt.Errorf("godas: column %q is not bool type", cn.name)
	}
	mask := make([]bool, ctx.n)
	for i := 0; i < ctx.n; i++ {
		if v, ok := s.GetBool(i); ok {
			mask[i] = v
		}
	}
	return mask, nil
}

func (c *Column) EvalValue(cols map[string]*series.Series, n int) (*series.Series, error) {
	if c == nil || c.node == nil {
		return nil, fmt.Errorf("godas: nil value expression")
	}
	return newEvalCtx(cols, n).evalValue(c.node)
}

type colNode struct{ name string }

func (n *colNode) repr() string { return n.name }

func (n *colNode) eval(c *evalCtx) (*series.Series, error) {
	return columnSeries(c, n.name)
}

type litNode struct {
	val any
}

func (n *litNode) repr() string { return formatOperand(n.val) }

func (n *litNode) eval(c *evalCtx) (*series.Series, error) {
	return constSeries(n.val, c.n)
}

func constSeries(v any, n int) (*series.Series, error) {
	switch x := v.(type) {
	case string:
		data := make([]string, n)
		for i := range data {
			data[i] = x
		}
		return series.NewString("literal", data), nil
	case bool:
		data := make([]bool, n)
		for i := range data {
			data[i] = x
		}
		return series.NewBool("literal", data), nil
	case time.Time:
		data := make([]time.Time, n)
		for i := range data {
			data[i] = x
		}
		return series.NewTime("literal", data), nil
	case float64, float32:
		f, err := series.Coerce(series.Float64, v)
		if err != nil {
			return nil, err
		}
		data := make([]float64, n)
		for i := range data {
			data[i] = f.(float64)
		}
		return series.NewFloat64("literal", data), nil
	default:
		iv, err := series.Coerce(series.Int64, v)
		if err != nil {
			fv, ferr := series.Coerce(series.Float64, v)
			if ferr != nil {
				return nil, fmt.Errorf("godas: unsupported literal %v (%T)", v, v)
			}
			data := make([]float64, n)
			for i := range data {
				data[i] = fv.(float64)
			}
			return series.NewFloat64("literal", data), nil
		}
		data := make([]int64, n)
		for i := range data {
			data[i] = iv.(int64)
		}
		return series.NewInt64("literal", data), nil
	}
}

func toColumn(v any) *Column {
	if c, ok := v.(*Column); ok {
		return c
	}
	return &Column{node: &litNode{val: v}}
}

type binaryOp int

const (
	binAdd binaryOp = iota
	binSub
	binMul
	binDiv
	binMod
	binPow
)

var binarySymbols = map[binaryOp]string{
	binAdd: "+",
	binSub: "-",
	binMul: "*",
	binDiv: "/",
	binMod: "%",
	binPow: "^",
}

type binaryNode struct {
	op    binaryOp
	left  *Column
	right *Column
}

func (n *binaryNode) repr() string {
	return fmt.Sprintf("(%s %s %s)", n.left.node.repr(), binarySymbols[n.op], n.right.node.repr())
}

func (n *binaryNode) eval(c *evalCtx) (*series.Series, error) {
	left, err := c.evalValue(n.left.node)
	if err != nil {
		return nil, err
	}
	right, err := c.evalValue(n.right.node)
	if err != nil {
		return nil, err
	}
	if !left.IsNumeric() || !right.IsNumeric() {
		return nil, fmt.Errorf("godas: arithmetic requires numeric operands, got %s and %s", left.DType(), right.DType())
	}
	keepInt := left.DType() == series.Int64 && right.DType() == series.Int64 && n.op != binDiv && n.op != binPow
	if keepInt {
		data := make([]int64, c.n)
		nulls := make([]bool, c.n)
		lraw := left.RawInts()
		rraw := right.RawInts()
		for i := 0; i < c.n; i++ {
			if left.IsNull(i) || right.IsNull(i) {
				nulls[i] = true
				continue
			}
			a, b := lraw[i], rraw[i]
			var out int64
			switch n.op {
			case binAdd:
				out = a + b
			case binSub:
				out = a - b
			case binMul:
				out = a * b
			case binMod:
				if b == 0 {
					nulls[i] = true
					continue
				}
				if a == math.MinInt64 && b == -1 {
					out = 0
				} else {
					out = a % b
				}
			}
			data[i] = out
		}
		res := series.NewInt64(n.repr(), data)
		copy(res.Nulls(), nulls)
		return res, nil
	}
	data := make([]float64, c.n)
	for i := 0; i < c.n; i++ {
		data[i] = math.NaN()
		v, ok := numericAt(left, right, i)
		if !ok {
			continue
		}
		a, b := v[0], v[1]
		var out float64
		switch n.op {
		case binAdd:
			out = a + b
		case binSub:
			out = a - b
		case binMul:
			out = a * b
		case binDiv:
			if b == 0 {
				out = math.NaN()
			} else {
				out = a / b
			}
		case binMod:
			if b == 0 {
				out = math.NaN()
			} else {
				out = math.Mod(a, b)
			}
		case binPow:
			out = math.Pow(a, b)
		}
		data[i] = out
	}
	return series.NewFloat64(n.repr(), data), nil
}

func numericAt(left, right *series.Series, i int) ([2]float64, bool) {
	var out [2]float64
	if left.DType() == series.Int64 {
		v, ok := left.GetInt64(i)
		if !ok {
			return out, false
		}
		out[0] = float64(v)
	} else {
		v, ok := left.GetFloat64(i)
		if !ok {
			return out, false
		}
		out[0] = v
	}
	if right.DType() == series.Int64 {
		v, ok := right.GetInt64(i)
		if !ok {
			return out, false
		}
		out[1] = float64(v)
	} else {
		v, ok := right.GetFloat64(i)
		if !ok {
			return out, false
		}
		out[1] = v
	}
	return out, true
}

func (c *Column) Add(other any) *Column {
	return &Column{node: &binaryNode{op: binAdd, left: c, right: toColumn(other)}}
}

func (c *Column) Sub(other any) *Column {
	return &Column{node: &binaryNode{op: binSub, left: c, right: toColumn(other)}}
}

func (c *Column) Mul(other any) *Column {
	return &Column{node: &binaryNode{op: binMul, left: c, right: toColumn(other)}}
}

func (c *Column) Div(other any) *Column {
	return &Column{node: &binaryNode{op: binDiv, left: c, right: toColumn(other)}}
}

func (c *Column) Mod(other any) *Column {
	return &Column{node: &binaryNode{op: binMod, left: c, right: toColumn(other)}}
}

func (c *Column) Pow(other any) *Column {
	return &Column{node: &binaryNode{op: binPow, left: c, right: toColumn(other)}}
}

type mathOp int

const (
	mathAbs mathOp = iota
	mathRound
	mathFloor
	mathCeil
	mathSqrt
	mathLog
	mathLog10
	mathExp
	mathNeg
)

var mathSymbols = map[mathOp]string{
	mathAbs:   "abs",
	mathRound: "round",
	mathFloor: "floor",
	mathCeil:  "ceil",
	mathSqrt:  "sqrt",
	mathLog:   "log",
	mathLog10: "log10",
	mathExp:   "exp",
	mathNeg:   "neg",
}

type mathNode struct {
	op       mathOp
	src      *Column
	decimals int
}

func (n *mathNode) repr() string {
	if n.op == mathRound {
		return fmt.Sprintf("round(%s, %d)", n.src.node.repr(), n.decimals)
	}
	return fmt.Sprintf("%s(%s)", mathSymbols[n.op], n.src.node.repr())
}

func (n *mathNode) eval(c *evalCtx) (*series.Series, error) {
	src, err := c.evalValue(n.src.node)
	if err != nil {
		return nil, err
	}
	if !src.IsNumeric() {
		return nil, fmt.Errorf("godas: %s requires numeric column, got %s", mathSymbols[n.op], src.DType())
	}
	intResult := src.DType() == series.Int64 && (n.op == mathAbs || n.op == mathFloor || n.op == mathCeil || n.op == mathNeg || (n.op == mathRound && n.decimals >= 0))
	if intResult {
		data := make([]int64, c.n)
		nulls := make([]bool, c.n)
		for i := 0; i < c.n; i++ {
			v, ok := src.GetInt64(i)
			if !ok {
				nulls[i] = true
				continue
			}
			switch n.op {
			case mathAbs:
				if v < 0 {
					v = -v
				}
			case mathNeg:
				v = -v
			}
			data[i] = v
		}
		res := series.NewInt64(n.repr(), data)
		copy(res.Nulls(), nulls)
		return res, nil
	}
	data := make([]float64, c.n)
	factor := 1.0
	if n.op == mathRound {
		factor = math.Pow10(n.decimals)
	}
	for i := 0; i < c.n; i++ {
		v, ok := src.GetFloat64(i)
		if !ok {
			data[i] = math.NaN()
			continue
		}
		switch n.op {
		case mathAbs:
			v = math.Abs(v)
		case mathRound:
			if factor == 0 {
				v = math.Round(v*factor) / factor
			} else {
				v = math.Round(v*factor) / factor
			}
		case mathFloor:
			v = math.Floor(v)
		case mathCeil:
			v = math.Ceil(v)
		case mathSqrt:
			v = math.Sqrt(v)
		case mathLog:
			v = math.Log(v)
		case mathLog10:
			v = math.Log10(v)
		case mathExp:
			v = math.Exp(v)
		case mathNeg:
			v = -v
		}
		data[i] = v
	}
	return series.NewFloat64(n.repr(), data), nil
}

func (c *Column) Abs() *Column {
	return &Column{node: &mathNode{op: mathAbs, src: c}}
}

func (c *Column) Round(decimals int) *Column {
	return &Column{node: &mathNode{op: mathRound, src: c, decimals: decimals}}
}

func (c *Column) Floor() *Column {
	return &Column{node: &mathNode{op: mathFloor, src: c}}
}

func (c *Column) Ceil() *Column {
	return &Column{node: &mathNode{op: mathCeil, src: c}}
}

func (c *Column) Sqrt() *Column {
	return &Column{node: &mathNode{op: mathSqrt, src: c}}
}

func (c *Column) Log() *Column {
	return &Column{node: &mathNode{op: mathLog, src: c}}
}

func (c *Column) Log10() *Column {
	return &Column{node: &mathNode{op: mathLog10, src: c}}
}

func (c *Column) Exp() *Column {
	return &Column{node: &mathNode{op: mathExp, src: c}}
}

func (c *Column) Neg() *Column {
	return &Column{node: &mathNode{op: mathNeg, src: c}}
}

type strNode struct {
	op  string
	src *Column
}

func (n *strNode) repr() string {
	return fmt.Sprintf("%s(%s)", n.op, n.src.node.repr())
}

func (n *strNode) eval(c *evalCtx) (*series.Series, error) {
	src, err := c.evalValue(n.src.node)
	if err != nil {
		return nil, err
	}
	if src.DType() != series.String {
		return nil, fmt.Errorf("godas: %s requires string column, got %s", n.op, src.DType())
	}
	data := make([]string, c.n)
	nulls := make([]bool, c.n)
	for i := 0; i < c.n; i++ {
		v, ok := src.GetString(i)
		if !ok {
			nulls[i] = true
			continue
		}
		switch n.op {
		case "lower":
			v = strings.ToLower(v)
		case "upper":
			v = strings.ToUpper(v)
		case "trim":
			v = strings.TrimSpace(v)
		}
		data[i] = v
	}
	res := series.NewString(n.repr(), data)
	copy(res.Nulls(), nulls)
	return res, nil
}

func (c *Column) Lower() *Column { return &Column{node: &strNode{op: "lower", src: c}} }
func (c *Column) Upper() *Column { return &Column{node: &strNode{op: "upper", src: c}} }
func (c *Column) Trim() *Column  { return &Column{node: &strNode{op: "trim", src: c}} }

type lenNode struct{ src *Column }

func (n *lenNode) repr() string { return fmt.Sprintf("len(%s)", n.src.node.repr()) }

func (n *lenNode) eval(c *evalCtx) (*series.Series, error) {
	src, err := c.evalValue(n.src.node)
	if err != nil {
		return nil, err
	}
	if src.DType() != series.String {
		return nil, fmt.Errorf("godas: len requires string column, got %s", src.DType())
	}
	data := make([]int64, c.n)
	nulls := make([]bool, c.n)
	for i := 0; i < c.n; i++ {
		v, ok := src.GetString(i)
		if !ok {
			nulls[i] = true
			continue
		}
		data[i] = int64(utf8.RuneCountInString(v))
	}
	res := series.NewInt64(n.repr(), data)
	copy(res.Nulls(), nulls)
	return res, nil
}

func (c *Column) Len() *Column {
	return &Column{node: &lenNode{src: c}}
}

type substrNode struct {
	src    *Column
	start  int
	length int
}

func (n *substrNode) repr() string {
	return fmt.Sprintf("substr(%s, %d, %d)", n.src.node.repr(), n.start, n.length)
}

func (n *substrNode) eval(c *evalCtx) (*series.Series, error) {
	src, err := c.evalValue(n.src.node)
	if err != nil {
		return nil, err
	}
	if src.DType() != series.String {
		return nil, fmt.Errorf("godas: substr requires string column, got %s", src.DType())
	}
	data := make([]string, c.n)
	nulls := make([]bool, c.n)
	for i := 0; i < c.n; i++ {
		v, ok := src.GetString(i)
		if !ok {
			nulls[i] = true
			continue
		}
		runes := []rune(v)
		start := n.start
		if start < 0 {
			start = 0
		}
		if start > len(runes) {
			start = len(runes)
		}
		end := len(runes)
		if n.length >= 0 && start+n.length < end {
			end = start + n.length
		}
		data[i] = string(runes[start:end])
	}
	res := series.NewString(n.repr(), data)
	copy(res.Nulls(), nulls)
	return res, nil
}

func (c *Column) Substr(start, length int) *Column {
	return &Column{node: &substrNode{src: c, start: start, length: length}}
}

type concatNode struct {
	left  *Column
	right *Column
}

func (n *concatNode) repr() string {
	return fmt.Sprintf("concat(%s, %s)", n.left.node.repr(), n.right.node.repr())
}

func (n *concatNode) eval(c *evalCtx) (*series.Series, error) {
	left, err := c.evalValue(n.left.node)
	if err != nil {
		return nil, err
	}
	right, err := c.evalValue(n.right.node)
	if err != nil {
		return nil, err
	}
	data := make([]string, c.n)
	nulls := make([]bool, c.n)
	for i := 0; i < c.n; i++ {
		a, aok := left.GetString(i)
		b, bok := right.GetString(i)
		if !aok || !bok {
			nulls[i] = true
			continue
		}
		data[i] = a + b
	}
	res := series.NewString(n.repr(), data)
	copy(res.Nulls(), nulls)
	return res, nil
}

func (c *Column) Concat(other any) *Column {
	return &Column{node: &concatNode{left: c, right: toColumn(other)}}
}

type castNode struct {
	src   *Column
	dtype series.DType
}

func (n *castNode) repr() string {
	return fmt.Sprintf("cast(%s as %s)", n.src.node.repr(), n.dtype)
}

func (n *castNode) eval(c *evalCtx) (*series.Series, error) {
	src, err := c.evalValue(n.src.node)
	if err != nil {
		return nil, err
	}
	return src.Cast(n.dtype)
}

func (c *Column) Cast(dtype series.DType) *Column {
	return &Column{node: &castNode{src: c, dtype: dtype}}
}

type fillNode struct {
	src   *Column
	value any
}

func (n *fillNode) repr() string {
	return fmt.Sprintf("fill(%s, %s)", n.src.node.repr(), formatOperand(n.value))
}

func (n *fillNode) eval(c *evalCtx) (*series.Series, error) {
	src, err := c.evalValue(n.src.node)
	if err != nil {
		return nil, err
	}
	return src.FillNull(n.value)
}

func (c *Column) Fill(value any) *Column {
	return &Column{node: &fillNode{src: c, value: value}}
}

type replaceNode struct {
	src *Column
	old any
	new any
}

func (n *replaceNode) repr() string {
	return fmt.Sprintf("replace(%s, %s, %s)", n.src.node.repr(), formatOperand(n.old), formatOperand(n.new))
}

func (n *replaceNode) eval(c *evalCtx) (*series.Series, error) {
	src, err := c.evalValue(n.src.node)
	if err != nil {
		return nil, err
	}
	return src.Replace(n.old, n.new)
}

func (c *Column) Replace(oldVal, newVal any) *Column {
	return &Column{node: &replaceNode{src: c, old: oldVal, new: newVal}}
}

type dateNode struct {
	src  *Column
	part string
}

func (n *dateNode) repr() string {
	return fmt.Sprintf("%s(%s)", n.part, n.src.node.repr())
}

func (n *dateNode) eval(c *evalCtx) (*series.Series, error) {
	src, err := c.evalValue(n.src.node)
	if err != nil {
		return nil, err
	}
	if src.DType() != series.Time {
		return nil, fmt.Errorf("godas: %s requires time column, got %s", n.part, src.DType())
	}
	data := make([]int64, c.n)
	nulls := make([]bool, c.n)
	for i := 0; i < c.n; i++ {
		t, ok := src.GetTime(i)
		if !ok {
			nulls[i] = true
			continue
		}
		switch n.part {
		case "year":
			data[i] = int64(t.Year())
		case "month":
			data[i] = int64(t.Month())
		case "day":
			data[i] = int64(t.Day())
		case "dayOfWeek":
			data[i] = int64(t.Weekday())
		case "hour":
			data[i] = int64(t.Hour())
		case "minute":
			data[i] = int64(t.Minute())
		case "second":
			data[i] = int64(t.Second())
		}
	}
	res := series.NewInt64(n.repr(), data)
	copy(res.Nulls(), nulls)
	return res, nil
}

func (c *Column) Year() *Column      { return &Column{node: &dateNode{src: c, part: "year"}} }
func (c *Column) Month() *Column     { return &Column{node: &dateNode{src: c, part: "month"}} }
func (c *Column) Day() *Column       { return &Column{node: &dateNode{src: c, part: "day"}} }
func (c *Column) DayOfWeek() *Column { return &Column{node: &dateNode{src: c, part: "dayOfWeek"}} }
func (c *Column) Hour() *Column      { return &Column{node: &dateNode{src: c, part: "hour"}} }
func (c *Column) Minute() *Column    { return &Column{node: &dateNode{src: c, part: "minute"}} }
func (c *Column) Second() *Column    { return &Column{node: &dateNode{src: c, part: "second"}} }

type WhenExpr struct {
	cond    Expr
	thenVal *Column
	elseVal *Column
}

func When(cond Expr, thenVal any) *WhenExpr {
	return &WhenExpr{cond: cond, thenVal: toColumn(thenVal)}
}

func (w *WhenExpr) Else(other any) *Column {
	return &Column{node: &whenNode{cond: w.cond, thenVal: w.thenVal, elseVal: toColumn(other)}}
}

type whenNode struct {
	cond    Expr
	thenVal *Column
	elseVal *Column
}

func (n *whenNode) repr() string {
	return fmt.Sprintf("when(%s, %s, %s)", n.cond.String(), n.thenVal.node.repr(), n.elseVal.node.repr())
}

func (n *whenNode) eval(c *evalCtx) (*series.Series, error) {
	mask, err := c.evalBool(n.cond)
	if err != nil {
		return nil, err
	}
	a, err := c.evalValue(n.thenVal.node)
	if err != nil {
		return nil, err
	}
	b, err := c.evalValue(n.elseVal.node)
	if err != nil {
		return nil, err
	}
	if a.DType() == b.DType() {
		return selectRows(n.repr(), mask, c.n, a, b)
	}
	if a.IsNumeric() && b.IsNumeric() {
		af, err := a.Cast(series.Float64)
		if err != nil {
			return nil, err
		}
		bf, err := b.Cast(series.Float64)
		if err != nil {
			return nil, err
		}
		return selectRows(n.repr(), mask, c.n, af, bf)
	}
	as, err := a.Cast(series.String)
	if err != nil {
		return nil, err
	}
	bs, err := b.Cast(series.String)
	if err != nil {
		return nil, err
	}
	return selectRows(n.repr(), mask, c.n, as, bs)
}

func selectRows(name string, mask []bool, n int, a, b *series.Series) (*series.Series, error) {
	switch a.DType() {
	case series.Float64:
		data := make([]float64, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			src := b
			if mask[i] {
				src = a
			}
			if src.IsNull(i) {
				data[i] = math.NaN()
				nulls[i] = true
				continue
			}
			data[i] = src.RawFloats()[i]
		}
		res := series.NewFloat64(name, data)
		copy(res.Nulls(), nulls)
		return res, nil
	case series.Int64:
		data := make([]int64, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			src := b
			if mask[i] {
				src = a
			}
			if src.IsNull(i) {
				nulls[i] = true
				continue
			}
			data[i] = src.RawInts()[i]
		}
		res := series.NewInt64(name, data)
		copy(res.Nulls(), nulls)
		return res, nil
	case series.String:
		data := make([]string, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			src := b
			if mask[i] {
				src = a
			}
			if src.IsNull(i) {
				nulls[i] = true
				continue
			}
			data[i] = src.RawStrings()[i]
		}
		res := series.NewString(name, data)
		copy(res.Nulls(), nulls)
		return res, nil
	case series.Bool:
		data := make([]bool, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			src := b
			if mask[i] {
				src = a
			}
			if src.IsNull(i) {
				nulls[i] = true
				continue
			}
			data[i] = src.RawBools()[i]
		}
		res := series.NewBool(name, data)
		copy(res.Nulls(), nulls)
		return res, nil
	case series.Time:
		data := make([]time.Time, n)
		nulls := make([]bool, n)
		for i := 0; i < n; i++ {
			src := b
			if mask[i] {
				src = a
			}
			if src.IsNull(i) {
				nulls[i] = true
				continue
			}
			data[i] = src.RawTimes()[i]
		}
		res := series.NewTime(name, data)
		copy(res.Nulls(), nulls)
		return res, nil
	default:
		return nil, fmt.Errorf("godas: cannot combine dtype %s", a.DType())
	}
}
