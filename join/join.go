package join

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/series"
)

type JoinType string

const (
	InnerJoin     JoinType = "inner"
	LeftJoin      JoinType = "left"
	RightJoin     JoinType = "right"
	FullJoin      JoinType = "full"
	CrossJoin     JoinType = "cross"
	LeftSemiJoin  JoinType = "semi"
	LeftAntiJoin  JoinType = "anti"
	OuterJoin     JoinType = "full"
	FullOuterJoin JoinType = "full"
	SemiJoin      JoinType = "semi"
	AntiJoin      JoinType = "anti"
)

type JoinOptions struct {
	How        JoinType
	On         []string
	Suffix     string
	Conditions []expr.Expr
}

type Options = JoinOptions

const leftPrefix = "\x00godas_left\x00"
const rightPrefix = "\x00godas_right\x00"

func LeftCol(col string) *expr.Column {
	return expr.Col(leftPrefix + col)
}

func RightCol(col string) *expr.Column {
	return expr.Col(rightPrefix + col)
}

func L(col string) *expr.Column {
	return LeftCol(col)
}

func R(col string) *expr.Column {
	return RightCol(col)
}

func Inner(left, right *dataframe.DataFrame, on ...string) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: InnerJoin, On: on})
}

func Left(left, right *dataframe.DataFrame, on ...string) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: LeftJoin, On: on})
}

func LeftOuter(left, right *dataframe.DataFrame, on ...string) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: LeftJoin, On: on})
}

func Right(left, right *dataframe.DataFrame, on ...string) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: RightJoin, On: on})
}

func Full(left, right *dataframe.DataFrame, on ...string) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: FullJoin, On: on})
}

func FullOuter(left, right *dataframe.DataFrame, on ...string) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: FullJoin, On: on})
}

func LeftSemi(left, right *dataframe.DataFrame, on ...string) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: LeftSemiJoin, On: on})
}

func LeftAnti(left, right *dataframe.DataFrame, on ...string) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: LeftAntiJoin, On: on})
}

func Cross(left, right *dataframe.DataFrame) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: CrossJoin})
}

func Merge(left, right *dataframe.DataFrame, on ...string) (*dataframe.DataFrame, error) {
	return Run(left, right, Options{How: InnerJoin, On: on})
}

func MergeWithOptions(left, right *dataframe.DataFrame, opts Options) (*dataframe.DataFrame, error) {
	return Run(left, right, opts)
}

func Union(left, right *dataframe.DataFrame) (*dataframe.DataFrame, error) {
	if left == nil || right == nil {
		return nil, fmt.Errorf("godas join: cannot union nil dataframe")
	}
	return left.Append(right)
}

func Concat(left, right *dataframe.DataFrame) (*dataframe.DataFrame, error) {
	return Union(left, right)
}

func UnionAll(frames ...*dataframe.DataFrame) (*dataframe.DataFrame, error) {
	if len(frames) == 0 {
		return nil, fmt.Errorf("godas join: union requires at least one dataframe")
	}
	if frames[0] == nil {
		return nil, fmt.Errorf("godas join: union received nil dataframe")
	}
	out := frames[0].Clone()
	for _, f := range frames[1:] {
		var err error
		out, err = out.Append(f)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func Run(left, right *dataframe.DataFrame, opts Options) (*dataframe.DataFrame, error) {
	if left == nil || right == nil {
		return nil, fmt.Errorf("godas join: nil dataframe")
	}
	how := opts.How
	if how == "" {
		how = InnerJoin
	}
	switch how {
	case InnerJoin, LeftJoin, RightJoin, FullJoin, CrossJoin, LeftSemiJoin, LeftAntiJoin:
	default:
		return nil, fmt.Errorf("godas join: unsupported join type %q", how)
	}
	suffix := opts.Suffix
	if suffix == "" {
		suffix = "_right"
	}
	if how == CrossJoin && len(opts.On) > 0 && len(opts.Conditions) == 0 {
		return nil, fmt.Errorf("godas join: cross join does not accept key columns")
	}
	if len(opts.On) == 0 && len(opts.Conditions) == 0 && how != CrossJoin {
		return nil, fmt.Errorf("godas join: %s requires join keys or conditions", how)
	}
	if err := validateOnColumns(left, right, opts.On); err != nil {
		return nil, err
	}
	if len(opts.On) > 0 {
		for _, k := range opts.On {
			if how == CrossJoin {
				return nil, fmt.Errorf("godas join: cross join does not accept key columns")
			}
			if err := compatibleKeyTypes(left.MustCol(k), right.MustCol(k), k); err != nil {
				return nil, err
			}
		}
	}
	candidatesL, candidatesR, err := buildCandidates(left, right, opts.On, how == CrossJoin || len(opts.On) == 0)
	if err != nil {
		return nil, err
	}
	if len(opts.Conditions) > 0 && len(candidatesL) > 0 {
		mask, err := evalConditions(left, right, candidatesL, candidatesR, opts.Conditions)
		if err != nil {
			return nil, err
		}
		filteredL := make([]int, 0, len(candidatesL))
		filteredR := make([]int, 0, len(candidatesR))
		for i, keep := range mask {
			if keep {
				filteredL = append(filteredL, candidatesL[i])
				filteredR = append(filteredR, candidatesR[i])
			}
		}
		candidatesL, candidatesR = filteredL, filteredR
	}
	if how == LeftSemiJoin || how == LeftAntiJoin {
		return buildSemi(left, candidatesL, how)
	}
	leftRows, rightRows := shapeRows(left.NRows(), right.NRows(), candidatesL, candidatesR, how)
	return buildResult(left, right, opts.On, suffix, leftRows, rightRows, how)
}

func (o Options) Run(left, right *dataframe.DataFrame) (*dataframe.DataFrame, error) {
	return Run(left, right, o)
}

func validateOnColumns(left, right *dataframe.DataFrame, on []string) error {
	for _, k := range on {
		if !left.HasCol(k) {
			return fmt.Errorf("godas join: left key column %q not found", k)
		}
		if !right.HasCol(k) {
			return fmt.Errorf("godas join: right key column %q not found", k)
		}
	}
	return nil
}

func compatibleKeyTypes(ls, rs *series.Series, name string) error {
	if ls.DType() == rs.DType() {
		return nil
	}
	if ls.IsNumeric() && rs.IsNumeric() {
		return nil
	}
	return fmt.Errorf("godas join: key column %q type mismatch: %s vs %s", name, ls.DType(), rs.DType())
}

func buildCandidates(left, right *dataframe.DataFrame, on []string, cross bool) ([]int, []int, error) {
	if cross || len(on) == 0 {
		total := left.NRows() * right.NRows()
		if total < 0 {
			return nil, nil, fmt.Errorf("godas join: candidate count overflow")
		}
		ls := make([]int, 0, total)
		rs := make([]int, 0, total)
		for li := 0; li < left.NRows(); li++ {
			for ri := 0; ri < right.NRows(); ri++ {
				ls = append(ls, li)
				rs = append(rs, ri)
			}
		}
		return ls, rs, nil
	}
	leftKeys := make([]*series.Series, len(on))
	rightKeys := make([]*series.Series, len(on))
	mixedNumeric := make([]bool, len(on))
	for i, k := range on {
		leftKeys[i] = left.MustCol(k)
		rightKeys[i] = right.MustCol(k)
		mixedNumeric[i] = leftKeys[i].DType() != rightKeys[i].DType()
	}
	index := make(map[string][]int, right.NRows())
	for ri := 0; ri < right.NRows(); ri++ {
		key, ok := joinKey(rightKeys, ri, mixedNumeric)
		if !ok {
			continue
		}
		index[key] = append(index[key], ri)
	}
	ls := make([]int, 0)
	rs := make([]int, 0)
	for li := 0; li < left.NRows(); li++ {
		key, ok := joinKey(leftKeys, li, mixedNumeric)
		if !ok {
			continue
		}
		for _, ri := range index[key] {
			ls = append(ls, li)
			rs = append(rs, ri)
		}
	}
	return ls, rs, nil
}

func canonicalNumber(s *series.Series, row int) (string, bool) {
	if s.IsNull(row) {
		return "", false
	}
	switch s.DType() {
	case series.Int64:
		r := new(big.Rat).SetInt64(s.RawInts()[row])
		return r.RatString(), true
	case series.Float64:
		v := s.RawFloats()[row]
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return "", false
		}
		r := new(big.Rat).SetFloat64(v)
		if r == nil {
			return "", false
		}
		return r.RatString(), true
	default:
		return "", false
	}
}

func joinKey(keys []*series.Series, row int, mixedNumeric []bool) (string, bool) {
	var b strings.Builder
	for ki, s := range keys {
		if s.IsNull(row) {
			return "", false
		}
		if ki < len(mixedNumeric) && mixedNumeric[ki] {
			num, ok := canonicalNumber(s, row)
			if !ok {
				return "", false
			}
			b.WriteString("n")
			b.WriteString(num)
			b.WriteByte('|')
			continue
		}
		switch s.DType() {
		case series.Float64:
			v := s.RawFloats()[row]
			if v == 0 {
				v = 0
			}
			b.WriteString("f")
			b.WriteString(strconv.FormatUint(math.Float64bits(v), 16))
		case series.Int64:
			b.WriteString("i")
			b.WriteString(strconv.FormatInt(s.RawInts()[row], 10))
		case series.String:
			v := s.RawStrings()[row]
			b.WriteString("s")
			b.WriteString(strconv.Itoa(len(v)))
			b.WriteByte(':')
			b.WriteString(v)
		case series.Bool:
			if s.RawBools()[row] {
				b.WriteString("b1")
			} else {
				b.WriteString("b0")
			}
		case series.Time:
			b.WriteString("t")
			b.WriteString(strconv.FormatInt(s.RawTimes()[row].UnixNano(), 10))
		}
		b.WriteByte('|')
	}
	return b.String(), true
}

func evalConditions(left, right *dataframe.DataFrame, leftRows, rightRows []int, conds []expr.Expr) ([]bool, error) {
	n := len(leftRows)
	cols := make(map[string]*series.Series, left.NCols()*3+right.NCols()*3)
	for _, name := range left.ColumnNames() {
		src := left.MustCol(name)
		materialized := src.Reorder(leftRows)
		cols[leftPrefix+name] = materialized
		cols["left."+name] = materialized
		if _, exists := cols[name]; !exists {
			cols[name] = materialized
		}
	}
	for _, name := range right.ColumnNames() {
		src := right.MustCol(name)
		materialized := src.Reorder(rightRows)
		cols[rightPrefix+name] = materialized
		cols["right."+name] = materialized
		if _, exists := cols[name]; !exists {
			cols[name] = materialized
		}
	}
	mask := make([]bool, n)
	for i := range mask {
		mask[i] = true
	}
	for _, cond := range conds {
		if cond == nil {
			return nil, fmt.Errorf("godas join: nil join condition")
		}
		cm, err := cond.Eval(cols, n)
		if err != nil {
			return nil, fmt.Errorf("godas join: condition %s: %w", cond, err)
		}
		if len(cm) != n {
			return nil, fmt.Errorf("godas join: condition %s returned %d values for %d candidates", cond, len(cm), n)
		}
		for i := range mask {
			mask[i] = mask[i] && cm[i]
		}
	}
	return mask, nil
}

func shapeRows(leftN, rightN int, candidatesL, candidatesR []int, how JoinType) ([]int, []int) {
	switch how {
	case InnerJoin:
		return candidatesL, candidatesR
	case LeftJoin:
		byLeft := make(map[int][]int, leftN)
		for i, l := range candidatesL {
			byLeft[l] = append(byLeft[l], candidatesR[i])
		}
		ls := make([]int, 0, len(candidatesL)+leftN)
		rs := make([]int, 0, len(candidatesL)+leftN)
		for li := 0; li < leftN; li++ {
			matches := byLeft[li]
			if len(matches) == 0 {
				ls = append(ls, li)
				rs = append(rs, -1)
				continue
			}
			for _, ri := range matches {
				ls = append(ls, li)
				rs = append(rs, ri)
			}
		}
		return ls, rs
	case RightJoin:
		seen := make([]bool, rightN)
		for _, ri := range candidatesR {
			if ri >= 0 {
				seen[ri] = true
			}
		}
		ls := make([]int, 0, len(candidatesL)+rightN)
		rs := make([]int, 0, len(candidatesL)+rightN)
		ls = append(ls, candidatesL...)
		rs = append(rs, candidatesR...)
		for ri := 0; ri < rightN; ri++ {
			if !seen[ri] {
				ls = append(ls, -1)
				rs = append(rs, ri)
			}
		}
		return ls, rs
	case FullJoin:
		byLeft := make(map[int][]int, leftN)
		rightSeen := make([]bool, rightN)
		for i, l := range candidatesL {
			ri := candidatesR[i]
			byLeft[l] = append(byLeft[l], ri)
			if ri >= 0 {
				rightSeen[ri] = true
			}
		}
		ls := make([]int, 0, len(candidatesL)+leftN+rightN)
		rs := make([]int, 0, len(candidatesL)+leftN+rightN)
		for li := 0; li < leftN; li++ {
			matches := byLeft[li]
			if len(matches) == 0 {
				ls = append(ls, li)
				rs = append(rs, -1)
				continue
			}
			for _, ri := range matches {
				ls = append(ls, li)
				rs = append(rs, ri)
			}
		}
		for ri := 0; ri < rightN; ri++ {
			if !rightSeen[ri] {
				ls = append(ls, -1)
				rs = append(rs, ri)
			}
		}
		return ls, rs
	default:
		return candidatesL, candidatesR
	}
}

func buildSemi(left *dataframe.DataFrame, candidatesL []int, how JoinType) (*dataframe.DataFrame, error) {
	matched := make([]bool, left.NRows())
	for _, l := range candidatesL {
		if l >= 0 && l < len(matched) {
			matched[l] = true
		}
	}
	rows := make([]int, 0, left.NRows())
	for i := 0; i < left.NRows(); i++ {
		if (how == LeftSemiJoin && matched[i]) || (how == LeftAntiJoin && !matched[i]) {
			rows = append(rows, i)
		}
	}
	out := make([]*series.Series, left.NCols())
	for i, name := range left.ColumnNames() {
		s := left.MustCol(name).Reorder(rows)
		s.SetName(name)
		out[i] = s
	}
	return dataframe.New(out...)
}

func buildResult(left, right *dataframe.DataFrame, on []string, suffix string, leftRows, rightRows []int, how JoinType) (*dataframe.DataFrame, error) {
	onSet := make(map[string]struct{}, len(on))
	for _, k := range on {
		onSet[k] = struct{}{}
	}
	leftNames := left.ColumnNames()
	rightNames := right.ColumnNames()
	used := make(map[string]string, len(leftNames)+len(rightNames))
	for _, name := range leftNames {
		used[name] = "left"
	}
	type rightPlan struct {
		name    string
		outName string
	}
	rightPlans := make([]rightPlan, 0, len(rightNames))
	for _, name := range rightNames {
		if _, ok := onSet[name]; ok {
			continue
		}
		outName := name
		if _, clash := used[outName]; clash {
			outName = name + suffix
		}
		if prev, clash := used[outName]; clash {
			return nil, fmt.Errorf("godas join: output column %q collides between %s and right column %q; choose a different suffix", outName, prev, name)
		}
		used[outName] = "right"
		rightPlans = append(rightPlans, rightPlan{name: name, outName: outName})
	}
	outCols := make([]*series.Series, 0, len(leftNames)+len(rightPlans))
	for _, name := range leftNames {
		src := left.MustCol(name)
		col := src.Reorder(leftRows)
		col.SetName(name)
		if (how == RightJoin || how == FullJoin) && len(on) > 0 {
			if _, isKey := onSet[name]; isKey {
				fallback := right.MustCol(name)
				if col.DType() == series.Int64 && fallback.DType() == series.Float64 {
					col = widenKeyColumn(col, fallback, leftRows, rightRows)
				} else {
					fillFromFallback(col, fallback, leftRows, rightRows)
				}
			}
		}
		outCols = append(outCols, col)
	}
	for _, rp := range rightPlans {
		src := right.MustCol(rp.name)
		col := src.Reorder(rightRows)
		col.SetName(rp.outName)
		outCols = append(outCols, col)
	}
	return dataframe.New(outCols...)
}

func widenKeyColumn(left, right *series.Series, leftRows, rightRows []int) *series.Series {
	data := make([]float64, len(leftRows))
	nulls := make([]bool, len(leftRows))
	for i := range leftRows {
		if leftRows[i] >= 0 {
			if v, ok := left.GetFloat64(leftRows[i]); ok {
				data[i] = v
			} else {
				data[i] = math.NaN()
				nulls[i] = true
			}
			continue
		}
		if i < len(rightRows) && rightRows[i] >= 0 {
			if v, ok := right.GetFloat64(rightRows[i]); ok {
				data[i] = v
			} else {
				data[i] = math.NaN()
				nulls[i] = true
			}
		} else {
			data[i] = math.NaN()
			nulls[i] = true
		}
	}
	out := series.NewFloat64(left.Name(), data)
	copy(out.Nulls(), nulls)
	return out
}

func fillFromFallback(dst, fallback *series.Series, leftRows, rightRows []int) {
	if dst.DType() != fallback.DType() && !(dst.IsNumeric() && fallback.IsNumeric()) {
		return
	}
	dNulls := dst.Nulls()
	dstLen := dst.Len()
	for i := 0; i < dstLen && i < len(leftRows); i++ {
		if leftRows[i] >= 0 || i >= len(rightRows) || rightRows[i] < 0 {
			continue
		}
		ri := rightRows[i]
		if fallback.IsNull(ri) {
			dNulls[i] = true
			switch dst.DType() {
			case series.Float64:
				dst.RawFloats()[i] = math.NaN()
			case series.Int64:
				dst.RawInts()[i] = 0
			case series.String:
				dst.RawStrings()[i] = ""
			case series.Bool:
				dst.RawBools()[i] = false
			}
			continue
		}
		dNulls[i] = false
		switch dst.DType() {
		case series.Float64:
			f, ok := fallback.GetFloat64(ri)
			if !ok {
				dNulls[i] = true
				dst.RawFloats()[i] = math.NaN()
				continue
			}
			dst.RawFloats()[i] = f
		case series.Int64:
			n, ok := fallback.GetInt64(ri)
			if !ok {
				dNulls[i] = true
				dst.RawInts()[i] = 0
				continue
			}
			dst.RawInts()[i] = n
		case series.String:
			dst.RawStrings()[i] = fallback.RawStrings()[ri]
		case series.Bool:
			dst.RawBools()[i] = fallback.RawBools()[ri]
		case series.Time:
			dst.RawTimes()[i] = fallback.RawTimes()[ri]
		}
	}
}
