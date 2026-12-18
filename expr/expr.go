package expr

import (
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/tc4dy/godas/series"
)

type Expr interface {
	Eval(cols map[string]*series.Series, n int) ([]bool, error)
	String() string
}

type boolNode interface {
	Expr
	evalBool(c *evalCtx) ([]bool, error)
}

type evalCtx struct {
	cols     map[string]*series.Series
	n        int
	boolMemo map[string][]bool
	boolErr  map[string]error
	valMemo  map[string]*series.Series
	valErr   map[string]error
}

func newEvalCtx(cols map[string]*series.Series, n int) *evalCtx {
	return &evalCtx{
		cols:     cols,
		n:        n,
		boolMemo: make(map[string][]bool),
		boolErr:  make(map[string]error),
		valMemo:  make(map[string]*series.Series),
		valErr:   make(map[string]error),
	}
}

func (c *evalCtx) evalBool(e Expr) ([]bool, error) {
	if e == nil {
		return nil, fmt.Errorf("godas: nil expression")
	}
	key := e.String()
	if v, ok := c.boolMemo[key]; ok {
		return v, nil
	}
	if err, ok := c.boolErr[key]; ok {
		return nil, err
	}
	var mask []bool
	var err error
	if node, ok := e.(boolNode); ok {
		mask, err = node.evalBool(c)
	} else {
		mask, err = e.Eval(c.cols, c.n)
	}
	if err != nil {
		c.boolErr[key] = err
		return nil, err
	}
	if len(mask) != c.n {
		err = fmt.Errorf("godas: expression returned %d mask values for %d rows", len(mask), c.n)
		c.boolErr[key] = err
		return nil, err
	}
	c.boolMemo[key] = mask
	return mask, nil
}

func (c *evalCtx) evalValue(v valueNode) (*series.Series, error) {
	if v == nil {
		return nil, fmt.Errorf("godas: nil value expression")
	}
	key := v.repr()
	if s, ok := c.valMemo[key]; ok {
		return s, nil
	}
	if err, ok := c.valErr[key]; ok {
		return nil, err
	}
	s, err := v.eval(c)
	if err != nil {
		c.valErr[key] = err
		return nil, err
	}
	if s == nil {
		err = fmt.Errorf("godas: value expression %s produced nil series", key)
		c.valErr[key] = err
		return nil, err
	}
	if s.Len() < c.n {
		err = fmt.Errorf("godas: value expression %s produced %d values for %d rows", key, s.Len(), c.n)
		c.valErr[key] = err
		return nil, err
	}
	c.valMemo[key] = s
	return s, nil
}

func runBool(e Expr, cols map[string]*series.Series, n int) ([]bool, error) {
	return newEvalCtx(cols, n).evalBool(e)
}

func columnSeries(c *evalCtx, name string) (*series.Series, error) {
	s, ok := c.cols[name]
	if !ok {
		return nil, fmt.Errorf("godas: column %q not found", name)
	}
	if s.Len() < c.n {
		return nil, fmt.Errorf("godas: column %q has length %d, need %d", name, s.Len(), c.n)
	}
	return s, nil
}

type cmpOp int

const (
	opGt cmpOp = iota
	opGte
	opLt
	opLte
	opEq
	opNeq
)

type CmpExpr struct {
	left *Column
	op   cmpOp
	val  any
}

func (c *Column) Gt(val any) *CmpExpr  { return &CmpExpr{left: c, op: opGt, val: val} }
func (c *Column) Gte(val any) *CmpExpr { return &CmpExpr{left: c, op: opGte, val: val} }
func (c *Column) Lt(val any) *CmpExpr  { return &CmpExpr{left: c, op: opLt, val: val} }
func (c *Column) Lte(val any) *CmpExpr { return &CmpExpr{left: c, op: opLte, val: val} }
func (c *Column) Eq(val any) *CmpExpr  { return &CmpExpr{left: c, op: opEq, val: val} }
func (c *Column) Neq(val any) *CmpExpr { return &CmpExpr{left: c, op: opNeq, val: val} }

func (c *Column) Between(low, high any) Expr {
	return And(c.Gte(low), c.Lte(high))
}

func (c *Column) IsNull() *NullExpr {
	return &NullExpr{src: c, negate: false}
}

func (c *Column) IsNotNull() *NullExpr {
	return &NullExpr{src: c, negate: true}
}

var cmpSymbols = map[cmpOp]string{
	opGt:  ">",
	opGte: ">=",
	opLt:  "<",
	opLte: "<=",
	opEq:  "==",
	opNeq: "!=",
}

func (c *CmpExpr) String() string {
	return fmt.Sprintf("%s %s %s", c.left.node.repr(), cmpSymbols[c.op], formatOperand(c.val))
}

func (c *CmpExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(c, cols, n)
}

func (c *CmpExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	left, err := ctx.evalValue(c.left.node)
	if err != nil {
		return nil, err
	}
	mask := make([]bool, ctx.n)
	if rightCol, ok := c.val.(*Column); ok {
		right, err := ctx.evalValue(rightCol.node)
		if err != nil {
			return nil, err
		}
		if err := compareSeriesPair(left, right, c.op, mask, ctx.n); err != nil {
			return nil, err
		}
		return mask, nil
	}
	if err := compareSeriesLiteral(left, c.val, c.op, mask, ctx.n); err != nil {
		return nil, err
	}
	return mask, nil
}

func compareSeriesPair(left, right *series.Series, op cmpOp, mask []bool, n int) error {
	lt, rt := left.DType(), right.DType()
	if lt != rt {
		if isNumericDType(lt) && isNumericDType(rt) {
			for i := 0; i < n; i++ {
				a, aok := left.GetFloat64(i)
				b, bok := right.GetFloat64(i)
				if !aok || !bok {
					continue
				}
				mask[i] = applyCmp(a, b, op)
			}
			return nil
		}
		return fmt.Errorf("godas: cannot compare %s with %s", lt, rt)
	}
	for i := 0; i < n; i++ {
		if left.IsNull(i) || right.IsNull(i) {
			continue
		}
		switch lt {
		case series.Float64:
			mask[i] = applyCmp(left.RawFloats()[i], right.RawFloats()[i], op)
		case series.Int64:
			mask[i] = applyCmpInt(left.RawInts()[i], right.RawInts()[i], op)
		case series.String:
			mask[i] = applyCmpInt64(int64(strings.Compare(left.RawStrings()[i], right.RawStrings()[i])), 0, op)
		case series.Bool:
			a := left.RawBools()[i]
			b := right.RawBools()[i]
			switch op {
			case opEq:
				mask[i] = a == b
			case opNeq:
				mask[i] = a != b
			default:
				return fmt.Errorf("godas: operator %s not supported for bool comparison", cmpSymbols[op])
			}
		case series.Time:
			a := left.RawTimes()[i]
			b := right.RawTimes()[i]
			switch {
			case a.Before(b):
				mask[i] = applyCmpInt64(-1, 0, op)
			case a.After(b):
				mask[i] = applyCmpInt64(1, 0, op)
			default:
				mask[i] = applyCmpInt64(0, 0, op)
			}
		}
	}
	return nil
}

func compareSeriesLiteral(s *series.Series, lit any, op cmpOp, mask []bool, n int) error {
	if lit == nil {
		return fmt.Errorf("godas: cannot compare column %q with nil; use IsNull", s.Name())
	}
	switch s.DType() {
	case series.Float64:
		f, err := numericLiteralFloat(lit)
		if err != nil {
			return fmt.Errorf("godas: column %q: %w", s.Name(), err)
		}
		for i := 0; i < n; i++ {
			v, ok := s.GetFloat64(i)
			if !ok {
				continue
			}
			mask[i] = applyCmp(v, f, op)
		}
	case series.Int64:
		if iv, ok, err := intLiteral(lit); err != nil {
			return fmt.Errorf("godas: column %q: %w", s.Name(), err)
		} else if ok {
			for i := 0; i < n; i++ {
				v, vok := s.GetInt64(i)
				if !vok {
					continue
				}
				mask[i] = applyCmpInt(v, iv, op)
			}
			return nil
		}
		f, err := numericLiteralFloat(lit)
		if err != nil {
			return fmt.Errorf("godas: column %q: %w", s.Name(), err)
		}
		for i := 0; i < n; i++ {
			v, ok := s.GetFloat64(i)
			if !ok {
				continue
			}
			mask[i] = applyCmp(v, f, op)
		}
	case series.String:
		str, ok := lit.(string)
		if !ok {
			return fmt.Errorf("godas: column %q is string, cannot compare with %T", s.Name(), lit)
		}
		for i := 0; i < n; i++ {
			v, vok := s.GetString(i)
			if !vok {
				continue
			}
			mask[i] = applyCmpInt64(int64(strings.Compare(v, str)), 0, op)
		}
	case series.Bool:
		b, ok := lit.(bool)
		if !ok {
			return fmt.Errorf("godas: column %q is bool, cannot compare with %T", s.Name(), lit)
		}
		for i := 0; i < n; i++ {
			v, vok := s.GetBool(i)
			if !vok {
				continue
			}
			switch op {
			case opEq:
				mask[i] = v == b
			case opNeq:
				mask[i] = v != b
			default:
				return fmt.Errorf("godas: operator %s not supported for bool comparison", cmpSymbols[op])
			}
		}
	case series.Time:
		var t time.Time
		switch tv := lit.(type) {
		case time.Time:
			t = tv
		case string:
			parsed, err := time.Parse(time.RFC3339Nano, tv)
			if err != nil {
				return fmt.Errorf("godas: column %q: cannot parse time %q: %w", s.Name(), tv, err)
			}
			t = parsed
		default:
			return fmt.Errorf("godas: column %q is time, cannot compare with %T", s.Name(), lit)
		}
		for i := 0; i < n; i++ {
			v, vok := s.GetTime(i)
			if !vok {
				continue
			}
			switch {
			case v.Before(t):
				mask[i] = applyCmpInt64(-1, 0, op)
			case v.After(t):
				mask[i] = applyCmpInt64(1, 0, op)
			default:
				mask[i] = applyCmpInt64(0, 0, op)
			}
		}
	default:
		return fmt.Errorf("godas: unsupported column type %s", s.DType())
	}
	return nil
}

func evalCmp(a, b float64, op cmpOp) bool {
	switch op {
	case opGt:
		return a > b
	case opGte:
		return a >= b
	case opLt:
		return a < b
	case opLte:
		return a <= b
	case opEq:
		return a == b
	case opNeq:
		return a != b
	}
	return false
}

func applyCmp(a, b float64, op cmpOp) bool { return evalCmp(a, b, op) }

func applyCmpInt(a, b int64, op cmpOp) bool {
	switch op {
	case opGt:
		return a > b
	case opGte:
		return a >= b
	case opLt:
		return a < b
	case opLte:
		return a <= b
	case opEq:
		return a == b
	case opNeq:
		return a != b
	}
	return false
}

func applyCmpInt64(a, b int64, op cmpOp) bool { return applyCmpInt(a, b, op) }

func isNumericDType(d series.DType) bool {
	return d == series.Float64 || d == series.Int64
}

func numericLiteralFloat(v any) (float64, error) {
	switch x := v.(type) {
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case int:
		return float64(x), nil
	case int8:
		return float64(x), nil
	case int16:
		return float64(x), nil
	case int32:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case uint:
		return float64(x), nil
	case uint8:
		return float64(x), nil
	case uint16:
		return float64(x), nil
	case uint32:
		return float64(x), nil
	case uint64:
		return float64(x), nil
	default:
		return 0, fmt.Errorf("cannot compare with non-numeric value %T", v)
	}
}

func intLiteral(v any) (int64, bool, error) {
	switch x := v.(type) {
	case int:
		return int64(x), true, nil
	case int8:
		return int64(x), true, nil
	case int16:
		return int64(x), true, nil
	case int32:
		return int64(x), true, nil
	case int64:
		return x, true, nil
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, false, fmt.Errorf("literal %d overflows int64", x)
		}
		return int64(x), true, nil
	case uint8:
		return int64(x), true, nil
	case uint16:
		return int64(x), true, nil
	case uint32:
		return int64(x), true, nil
	case uint64:
		if x > math.MaxInt64 {
			return 0, false, fmt.Errorf("literal %d overflows int64", x)
		}
		return int64(x), true, nil
	case float32, float64:
		return 0, false, nil
	default:
		return 0, false, fmt.Errorf("cannot compare numeric column with %T", v)
	}
}

type AndExpr struct{ left, right Expr }
type OrExpr struct{ left, right Expr }
type NotExpr struct{ inner Expr }

func And(left, right Expr) *AndExpr { return &AndExpr{left: left, right: right} }
func Or(left, right Expr) *OrExpr   { return &OrExpr{left: left, right: right} }
func Not(inner Expr) *NotExpr       { return &NotExpr{inner: inner} }

func (a *AndExpr) String() string { return fmt.Sprintf("(%s AND %s)", a.left, a.right) }
func (a *OrExpr) String() string  { return fmt.Sprintf("(%s OR %s)", a.left, a.right) }
func (a *NotExpr) String() string { return fmt.Sprintf("NOT(%s)", a.inner) }

func (a *AndExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(a, cols, n)
}

func (a *OrExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(a, cols, n)
}

func (a *NotExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(a, cols, n)
}

func (a *AndExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	l, err := ctx.evalBool(a.left)
	if err != nil {
		return nil, err
	}
	r, err := ctx.evalBool(a.right)
	if err != nil {
		return nil, err
	}
	mask := make([]bool, ctx.n)
	for i := range mask {
		mask[i] = l[i] && r[i]
	}
	return mask, nil
}

func (a *OrExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	l, err := ctx.evalBool(a.left)
	if err != nil {
		return nil, err
	}
	r, err := ctx.evalBool(a.right)
	if err != nil {
		return nil, err
	}
	mask := make([]bool, ctx.n)
	for i := range mask {
		mask[i] = l[i] || r[i]
	}
	return mask, nil
}

func (a *NotExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	inner, err := ctx.evalBool(a.inner)
	if err != nil {
		return nil, err
	}
	mask := make([]bool, ctx.n)
	for i := range mask {
		mask[i] = !inner[i]
	}
	return mask, nil
}

type NullExpr struct {
	src    *Column
	negate bool
}

func (e *NullExpr) String() string {
	if e.negate {
		return fmt.Sprintf("%s IS NOT NULL", e.src.node.repr())
	}
	return fmt.Sprintf("%s IS NULL", e.src.node.repr())
}

func (e *NullExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(e, cols, n)
}

func (e *NullExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	s, err := ctx.evalValue(e.src.node)
	if err != nil {
		return nil, err
	}
	mask := make([]bool, ctx.n)
	for i := 0; i < ctx.n; i++ {
		isNull := s.IsNull(i)
		if e.negate {
			mask[i] = !isNull
		} else {
			mask[i] = isNull
		}
	}
	return mask, nil
}

type ContainsExpr struct {
	src    *Column
	substr string
}

func (c *Column) Contains(substr string) *ContainsExpr {
	return &ContainsExpr{src: c, substr: substr}
}

func (c *ContainsExpr) String() string {
	return fmt.Sprintf("%s contains %q", c.src.node.repr(), c.substr)
}

func (c *ContainsExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(c, cols, n)
}

func (c *ContainsExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	s, err := ctx.evalValue(c.src.node)
	if err != nil {
		return nil, err
	}
	if s.DType() != series.String {
		return nil, fmt.Errorf("godas: Contains requires string column, got %s", s.DType())
	}
	mask := make([]bool, ctx.n)
	for i := 0; i < ctx.n; i++ {
		sv, ok := s.GetString(i)
		if ok {
			mask[i] = strings.Contains(sv, c.substr)
		}
	}
	return mask, nil
}

type StartsWithExpr struct {
	src    *Column
	prefix string
}

func (c *Column) StartsWith(prefix string) *StartsWithExpr {
	return &StartsWithExpr{src: c, prefix: prefix}
}

func (e *StartsWithExpr) String() string {
	return fmt.Sprintf("%s startsWith %q", e.src.node.repr(), e.prefix)
}

func (e *StartsWithExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(e, cols, n)
}

func (e *StartsWithExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	s, err := ctx.evalValue(e.src.node)
	if err != nil {
		return nil, err
	}
	if s.DType() != series.String {
		return nil, fmt.Errorf("godas: StartsWith requires string column, got %s", s.DType())
	}
	mask := make([]bool, ctx.n)
	for i := 0; i < ctx.n; i++ {
		sv, ok := s.GetString(i)
		if ok {
			mask[i] = strings.HasPrefix(sv, e.prefix)
		}
	}
	return mask, nil
}

type EndsWithExpr struct {
	src    *Column
	suffix string
}

func (c *Column) EndsWith(suffix string) *EndsWithExpr {
	return &EndsWithExpr{src: c, suffix: suffix}
}

func (e *EndsWithExpr) String() string {
	return fmt.Sprintf("%s endsWith %q", e.src.node.repr(), e.suffix)
}

func (e *EndsWithExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(e, cols, n)
}

func (e *EndsWithExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	s, err := ctx.evalValue(e.src.node)
	if err != nil {
		return nil, err
	}
	if s.DType() != series.String {
		return nil, fmt.Errorf("godas: EndsWith requires string column, got %s", s.DType())
	}
	mask := make([]bool, ctx.n)
	for i := 0; i < ctx.n; i++ {
		sv, ok := s.GetString(i)
		if ok {
			mask[i] = strings.HasSuffix(sv, e.suffix)
		}
	}
	return mask, nil
}

type RegexExpr struct {
	src     *Column
	pattern string
}

func (c *Column) Matches(pattern string) *RegexExpr {
	return &RegexExpr{src: c, pattern: pattern}
}

func (e *RegexExpr) String() string {
	return fmt.Sprintf("%s matches %q", e.src.node.repr(), e.pattern)
}

func (e *RegexExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(e, cols, n)
}

func (e *RegexExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	s, err := ctx.evalValue(e.src.node)
	if err != nil {
		return nil, err
	}
	if s.DType() != series.String {
		return nil, fmt.Errorf("godas: Matches requires string column, got %s", s.DType())
	}
	re, err := regexp.Compile(e.pattern)
	if err != nil {
		return nil, fmt.Errorf("godas: invalid regex %q: %w", e.pattern, err)
	}
	mask := make([]bool, ctx.n)
	for i := 0; i < ctx.n; i++ {
		sv, ok := s.GetString(i)
		if ok {
			mask[i] = re.MatchString(sv)
		}
	}
	return mask, nil
}

type InExpr struct {
	src  *Column
	vals []any
}

func (c *Column) In(vals ...any) *InExpr {
	copied := make([]any, len(vals))
	copy(copied, vals)
	return &InExpr{src: c, vals: copied}
}

func (e *InExpr) String() string {
	parts := make([]string, len(e.vals))
	for i, v := range e.vals {
		parts[i] = formatOperand(v)
	}
	return fmt.Sprintf("%s in [%s]", e.src.node.repr(), strings.Join(parts, ", "))
}

func (e *InExpr) Eval(cols map[string]*series.Series, n int) ([]bool, error) {
	return runBool(e, cols, n)
}

func (e *InExpr) evalBool(ctx *evalCtx) ([]bool, error) {
	s, err := ctx.evalValue(e.src.node)
	if err != nil {
		return nil, err
	}
	mask := make([]bool, ctx.n)
	switch s.DType() {
	case series.String:
		set := make(map[string]struct{}, len(e.vals))
		for _, v := range e.vals {
			if v == nil {
				continue
			}
			cv, err := series.Coerce(series.String, v)
			if err != nil {
				return nil, fmt.Errorf("godas: In on column %q: %w", s.Name(), err)
			}
			set[cv.(string)] = struct{}{}
		}
		for i := 0; i < ctx.n; i++ {
			sv, ok := s.GetString(i)
			if !ok {
				continue
			}
			_, found := set[sv]
			mask[i] = found
		}
	case series.Int64:
		ints := make(map[int64]struct{}, len(e.vals))
		var floats []float64
		for _, v := range e.vals {
			if v == nil {
				continue
			}
			if iv, ok, err := intLiteral(v); err != nil {
				return nil, fmt.Errorf("godas: In on column %q: %w", s.Name(), err)
			} else if ok {
				ints[iv] = struct{}{}
				continue
			}
			fv, err := numericLiteralFloat(v)
			if err != nil {
				return nil, fmt.Errorf("godas: In on column %q: %w", s.Name(), err)
			}
			floats = append(floats, fv)
		}
		for i := 0; i < ctx.n; i++ {
			iv, ok := s.GetInt64(i)
			if !ok {
				continue
			}
			if _, found := ints[iv]; found {
				mask[i] = true
				continue
			}
			for _, fv := range floats {
				if float64(iv) == fv {
					mask[i] = true
					break
				}
			}
		}
	case series.Float64:
		set := make(map[float64]struct{}, len(e.vals))
		for _, v := range e.vals {
			if v == nil {
				continue
			}
			cv, err := series.Coerce(series.Float64, v)
			if err != nil {
				return nil, fmt.Errorf("godas: In on column %q: %w", s.Name(), err)
			}
			set[cv.(float64)] = struct{}{}
		}
		for i := 0; i < ctx.n; i++ {
			fv, ok := s.GetFloat64(i)
			if !ok {
				continue
			}
			_, found := set[fv]
			mask[i] = found
		}
	case series.Bool:
		set := make(map[bool]struct{}, len(e.vals))
		for _, v := range e.vals {
			if v == nil {
				continue
			}
			cv, err := series.Coerce(series.Bool, v)
			if err != nil {
				return nil, fmt.Errorf("godas: In on column %q: %w", s.Name(), err)
			}
			set[cv.(bool)] = struct{}{}
		}
		for i := 0; i < ctx.n; i++ {
			bv, ok := s.GetBool(i)
			if !ok {
				continue
			}
			_, found := set[bv]
			mask[i] = found
		}
	case series.Time:
		set := make(map[int64]struct{}, len(e.vals))
		for _, v := range e.vals {
			if v == nil {
				continue
			}
			cv, err := series.Coerce(series.Time, v)
			if err != nil {
				return nil, fmt.Errorf("godas: In on column %q: %w", s.Name(), err)
			}
			set[cv.(time.Time).UnixNano()] = struct{}{}
		}
		for i := 0; i < ctx.n; i++ {
			tv, ok := s.GetTime(i)
			if !ok {
				continue
			}
			_, found := set[tv.UnixNano()]
			mask[i] = found
		}
	}
	return mask, nil
}

func formatOperand(v any) string {
	switch x := v.(type) {
	case *Column:
		return x.node.repr()
	case string:
		return fmt.Sprintf("%q", x)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	default:
		return fmt.Sprintf("%v", v)
	}
}
