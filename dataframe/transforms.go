package dataframe

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/series"
	"github.com/tc4dy/godas/stats"
)

func (df *DataFrame) checkColumnLength(s *series.Series) error {
	if s == nil {
		return fmt.Errorf("godas: nil column")
	}
	if len(df.cols) > 0 && s.Len() != df.nrows {
		return fmt.Errorf("godas: column length %d does not match dataframe rows %d", s.Len(), df.nrows)
	}
	if len(df.cols) == 0 && df.nrows > 0 && s.Len() != df.nrows {
		return fmt.Errorf("godas: column length %d does not match dataframe rows %d", s.Len(), df.nrows)
	}
	return nil
}

func (df *DataFrame) WithExpr(name string, value *expr.Column) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if name == "" {
		return nil, fmt.Errorf("godas: column name cannot be empty")
	}
	if value == nil {
		return nil, fmt.Errorf("godas: nil expression")
	}
	s, err := value.EvalValue(df.colMap(), df.nrows)
	if err != nil {
		return nil, err
	}
	if s.Len() != df.nrows {
		return nil, fmt.Errorf("godas: expression produced %d values for %d rows", s.Len(), df.nrows)
	}
	return df.WithColumn(s.SetName(name))
}

func (df *DataFrame) WithExprs(exprs map[string]*expr.Column) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if len(exprs) == 0 {
		return df.Clone(), nil
	}
	names := make([]string, 0, len(exprs))
	for name := range exprs {
		names = append(names, name)
	}
	sort.Strings(names)
	out := df
	var err error
	for _, name := range names {
		out, err = out.WithExpr(name, exprs[name])
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (df *DataFrame) MustWithExpr(name string, value *expr.Column) *DataFrame {
	out, err := df.WithExpr(name, value)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) WithColumnAt(s *series.Series, idx int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if err := df.checkColumnLength(s); err != nil {
		return nil, err
	}
	if s.Name() == "" {
		return nil, fmt.Errorf("godas: column name cannot be empty")
	}
	remaining := make([]*series.Series, 0, len(df.cols))
	existing := -1
	for i, c := range df.cols {
		if c.Name() == s.Name() {
			existing = i
			continue
		}
		remaining = append(remaining, c)
	}
	insertAt := idx
	if existing >= 0 && existing < idx {
		insertAt--
	}
	if insertAt < 0 || insertAt > len(remaining) {
		return nil, fmt.Errorf("godas: column position %d out of bounds for %d columns", idx, len(df.cols))
	}
	newCols := make([]*series.Series, 0, len(remaining)+1)
	newCols = append(newCols, remaining[:insertAt]...)
	newCols = append(newCols, s)
	newCols = append(newCols, remaining[insertAt:]...)
	return New(newCols...)
}

func (df *DataFrame) MustWithColumnAt(s *series.Series, idx int) *DataFrame {
	out, err := df.WithColumnAt(s, idx)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Apply(fn func(*series.Series) (*series.Series, error)) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if fn == nil {
		return nil, fmt.Errorf("godas: apply function cannot be nil")
	}
	out := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		res, err := fn(c)
		if err != nil {
			return nil, fmt.Errorf("godas: apply on column %q: %w", c.Name(), err)
		}
		if res == nil {
			return nil, fmt.Errorf("godas: apply on column %q returned nil series", c.Name())
		}
		if res.Len() != df.nrows {
			return nil, fmt.Errorf("godas: apply on column %q returned %d rows, expected %d", c.Name(), res.Len(), df.nrows)
		}
		if res.Name() == "" {
			res = res.SetName(c.Name())
		}
		out[i] = res
	}
	return New(out...)
}

func (df *DataFrame) MustApply(fn func(*series.Series) (*series.Series, error)) *DataFrame {
	out, err := df.Apply(fn)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Map(fn func(any) (any, error)) (*DataFrame, error) {
	return df.Apply(func(s *series.Series) (*series.Series, error) {
		return s.Map(fn)
	})
}

func (df *DataFrame) MapColumn(col string, fn func(any) (any, error)) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if fn == nil {
		return nil, fmt.Errorf("godas: map function cannot be nil")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	mapped, err := s.Map(fn)
	if err != nil {
		return nil, err
	}
	mapped.SetName(col)
	return df.WithColumn(mapped)
}

func (df *DataFrame) FillNA(value any) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if value == nil {
		return df.Clone(), nil
	}
	if mapping, ok := value.(map[string]any); ok {
		out := df
		for _, name := range df.ColumnNames() {
			fill, present := mapping[name]
			if !present || fill == nil {
				continue
			}
			s, err := out.Col(name)
			if err != nil {
				return nil, err
			}
			filled, err := s.FillNull(fill)
			if err != nil {
				return nil, fmt.Errorf("godas: fill column %q: %w", name, err)
			}
			out, err = out.WithColumn(filled)
			if err != nil {
				return nil, err
			}
		}
		for name := range mapping {
			if !df.HasCol(name) {
				return nil, fmt.Errorf("godas: fill column %q not found", name)
			}
		}
		return out, nil
	}
	out := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		if !seriesHasColumnNull(c) {
			out[i] = c
			continue
		}
		filled, err := c.FillNull(value)
		if err != nil {
			return nil, fmt.Errorf("godas: fill column %q: %w", c.Name(), err)
		}
		out[i] = filled
	}
	return New(out...)
}

func seriesHasColumnNull(s *series.Series) bool {
	if s == nil {
		return false
	}
	nulls := s.Nulls()
	for _, n := range nulls {
		if n {
			return true
		}
	}
	return false
}

func (df *DataFrame) MustFillNA(value any) *DataFrame {
	out, err := df.FillNA(value)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) DropNA(subset ...string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if err := df.EnsureColumns(subset...); err != nil {
		return nil, err
	}
	names := df.ColumnNames()
	if len(subset) > 0 {
		names = subset
	}
	mask := make([]bool, df.nrows)
	for i := 0; i < df.nrows; i++ {
		keep := true
		for _, name := range names {
			s := df.MustCol(name)
			if s.IsNull(i) {
				keep = false
				break
			}
		}
		mask[i] = keep
	}
	newCols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		newCols[i] = c.Filter(mask)
	}
	return New(newCols...)
}

func (df *DataFrame) MustDropNA(subset ...string) *DataFrame {
	out, err := df.DropNA(subset...)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Replace(oldVal, newVal any, columns ...string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if err := df.EnsureColumns(columns...); err != nil {
		return nil, err
	}
	explicit := len(columns) > 0
	names := df.ColumnNames()
	if explicit {
		names = columns
	}
	out := df
	for _, name := range names {
		s, err := out.Col(name)
		if err != nil {
			return nil, err
		}
		replaced, err := s.Replace(oldVal, newVal)
		if err != nil {
			if explicit {
				return nil, err
			}
			continue
		}
		if replaced == s {
			continue
		}
		out, err = out.WithColumn(replaced)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (df *DataFrame) MustReplace(oldVal, newVal any, columns ...string) *DataFrame {
	out, err := df.Replace(oldVal, newVal, columns...)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Clip(low, high float64, columns ...string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if math.IsNaN(low) || math.IsNaN(high) || low > high {
		return nil, fmt.Errorf("godas: invalid clip bounds [%v, %v]", low, high)
	}
	if err := df.EnsureColumns(columns...); err != nil {
		return nil, err
	}
	explicit := len(columns) > 0
	names := df.ColumnNames()
	if explicit {
		names = columns
	}
	out := df
	for _, name := range names {
		s, err := out.Col(name)
		if err != nil {
			return nil, err
		}
		if !s.IsNumeric() {
			if explicit {
				return nil, fmt.Errorf("godas: clip requires numeric column, got %s for %q", s.DType(), name)
			}
			continue
		}
		clipped, err := s.Clip(low, high)
		if err != nil {
			return nil, err
		}
		out, err = out.WithColumn(clipped)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (df *DataFrame) MustClip(low, high float64, columns ...string) *DataFrame {
	out, err := df.Clip(low, high, columns...)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Winsorize(lowQ, highQ float64, columns ...string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if math.IsNaN(lowQ) || math.IsNaN(highQ) || lowQ < 0 || highQ > 1 || lowQ > highQ {
		return nil, fmt.Errorf("godas: invalid winsorize quantiles [%v, %v]", lowQ, highQ)
	}
	if err := df.EnsureColumns(columns...); err != nil {
		return nil, err
	}
	explicit := len(columns) > 0
	names := df.ColumnNames()
	if explicit {
		names = columns
	}
	out := df
	for _, name := range names {
		s, err := out.Col(name)
		if err != nil {
			return nil, err
		}
		if !s.IsNumeric() {
			if explicit {
				return nil, fmt.Errorf("godas: winsorize requires numeric column, got %s for %q", s.DType(), name)
			}
			continue
		}
		if stats.Count(s) == 0 {
			continue
		}
		low := stats.Quantile(s, lowQ)
		high := stats.Quantile(s, highQ)
		clipped, err := s.Clip(low, high)
		if err != nil {
			return nil, err
		}
		out, err = out.WithColumn(clipped)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (df *DataFrame) MustWinsorize(lowQ, highQ float64, columns ...string) *DataFrame {
	out, err := df.Winsorize(lowQ, highQ, columns...)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Discretize(col string, bins int) (*series.Series, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if bins < 1 {
		return nil, fmt.Errorf("godas: bins must be at least 1, got %d", bins)
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	if !s.IsNumeric() {
		return nil, fmt.Errorf("godas: discretize requires numeric column, got %s", s.DType())
	}
	name := col + "_bin"
	data := make([]int64, s.Len())
	nulls := make([]bool, s.Len())
	if s.Len() == 0 {
		return series.NewInt64(name, data), nil
	}
	lo := math.Inf(1)
	hi := math.Inf(-1)
	for i := 0; i < s.Len(); i++ {
		v, ok := s.GetFloat64(i)
		if !ok {
			continue
		}
		if v < lo {
			lo = v
		}
		if v > hi {
			hi = v
		}
	}
	if math.IsInf(lo, 0) {
		for i := range nulls {
			nulls[i] = true
		}
		res := series.NewInt64(name, data)
		copy(res.Nulls(), nulls)
		return res, nil
	}
	width := (hi - lo) / float64(bins)
	if width <= 0 {
		width = 1
	}
	for i := 0; i < s.Len(); i++ {
		v, ok := s.GetFloat64(i)
		if !ok {
			nulls[i] = true
			continue
		}
		b := int(math.Floor((v - lo) / width))
		if b >= bins {
			b = bins - 1
		}
		if b < 0 {
			b = 0
		}
		data[i] = int64(b)
	}
	res := series.NewInt64(name, data)
	copy(res.Nulls(), nulls)
	return res, nil
}

func (df *DataFrame) Bin(col string, bins int) (*series.Series, error) {
	return df.Discretize(col, bins)
}

func (df *DataFrame) DiscretizeQuantile(col string, bins int) (*series.Series, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if bins < 1 {
		return nil, fmt.Errorf("godas: bins must be at least 1, got %d", bins)
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	if !s.IsNumeric() {
		return nil, fmt.Errorf("godas: discretize requires numeric column, got %s", s.DType())
	}
	name := col + "_bin"
	data := make([]int64, s.Len())
	nulls := make([]bool, s.Len())
	if s.Len() == 0 {
		return series.NewInt64(name, data), nil
	}
	values := make([]float64, 0, s.Len())
	for i := 0; i < s.Len(); i++ {
		if v, ok := s.GetFloat64(i); ok {
			values = append(values, v)
		}
	}
	if len(values) == 0 {
		for i := range nulls {
			nulls[i] = true
		}
		res := series.NewInt64(name, data)
		copy(res.Nulls(), nulls)
		return res, nil
	}
	sort.Float64s(values)
	edges := make([]float64, bins+1)
	for i := 0; i <= bins; i++ {
		if i == 0 {
			edges[i] = values[0]
			continue
		}
		if i == bins {
			edges[i] = values[len(values)-1]
			continue
		}
		edges[i] = stats.Quantile(s, float64(i)/float64(bins))
	}
	for i := 0; i < s.Len(); i++ {
		v, ok := s.GetFloat64(i)
		if !ok {
			nulls[i] = true
			continue
		}
		b := sort.Search(bins, func(j int) bool {
			return v < edges[j+1]
		})
		if b >= bins {
			b = bins - 1
		}
		data[i] = int64(b)
	}
	res := series.NewInt64(name, data)
	copy(res.Nulls(), nulls)
	return res, nil
}

func (df *DataFrame) Explode(col string, seps ...string) (*DataFrame, error) {
	sep := ","
	if len(seps) > 0 {
		sep = seps[0]
	}
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	if s.DType() != series.String {
		return nil, fmt.Errorf("godas: explode requires string column, got %s for %q", s.DType(), col)
	}
	if sep == "" {
		sep = ","
	}
	rowIdx := make([]int, 0, df.nrows)
	exploded := make([]string, 0, df.nrows)
	nulls := make([]bool, 0, df.nrows)
	for i := 0; i < df.nrows; i++ {
		if s.IsNull(i) {
			rowIdx = append(rowIdx, i)
			exploded = append(exploded, "")
			nulls = append(nulls, true)
			continue
		}
		v, _ := s.GetString(i)
		parts := strings.Split(v, sep)
		for _, p := range parts {
			rowIdx = append(rowIdx, i)
			exploded = append(exploded, p)
			nulls = append(nulls, false)
		}
	}
	newCols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		if c.Name() == col {
			ex := series.NewString(col, exploded)
			copy(ex.Nulls(), nulls)
			newCols[i] = ex
			continue
		}
		newCols[i] = c.Reorder(rowIdx)
	}
	return New(newCols...)
}

func (df *DataFrame) MustExplode(col string, seps ...string) *DataFrame {
	out, err := df.Explode(col, seps...)
	if err != nil {
		panic(err)
	}
	return out
}

func categoryName(v any) string {
	if v == nil {
		return "null"
	}
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return fmt.Sprintf("%g", x)
	case int64:
		return fmt.Sprintf("%d", x)
	case bool:
		return fmt.Sprintf("%t", x)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	default:
		return fmt.Sprint(x)
	}
}

func pivotAgg(name string) (func(*series.Series) (any, error), error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "sum":
		return func(s *series.Series) (any, error) { return stats.Sum(s), nil }, nil
	case "mean", "avg":
		return func(s *series.Series) (any, error) {
			if stats.Count(s) == 0 {
				return math.NaN(), nil
			}
			return stats.Mean(s), nil
		}, nil
	case "min":
		return func(s *series.Series) (any, error) {
			if stats.Count(s) == 0 {
				return math.NaN(), nil
			}
			return stats.Min(s), nil
		}, nil
	case "max":
		return func(s *series.Series) (any, error) {
			if stats.Count(s) == 0 {
				return math.NaN(), nil
			}
			return stats.Max(s), nil
		}, nil
	case "median":
		return func(s *series.Series) (any, error) {
			if stats.Count(s) == 0 {
				return math.NaN(), nil
			}
			return stats.Median(s), nil
		}, nil
	case "std":
		return func(s *series.Series) (any, error) {
			if stats.Count(s) == 0 {
				return math.NaN(), nil
			}
			return stats.Std(s), nil
		}, nil
	case "var":
		return func(s *series.Series) (any, error) {
			if stats.Count(s) == 0 {
				return math.NaN(), nil
			}
			return stats.Var(s), nil
		}, nil
	case "count":
		return func(s *series.Series) (any, error) { return float64(stats.Count(s)), nil }, nil
	default:
		return nil, fmt.Errorf("godas: unsupported pivot aggregation %q", name)
	}
}

type pivotTuple struct {
	row    any
	column any
}

func (df *DataFrame) Pivot(indexCol, pivotCol, valueCol, aggFunc string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if err := df.EnsureColumns(indexCol, pivotCol, valueCol); err != nil {
		return nil, err
	}
	indexSeries, _ := df.Col(indexCol)
	pivotSeries, _ := df.Col(pivotCol)
	valueSeries, _ := df.Col(valueCol)
	if !valueSeries.IsNumeric() {
		return nil, fmt.Errorf("godas: pivot value column %q must be numeric, got %s", valueCol, valueSeries.DType())
	}
	aggr, err := pivotAgg(aggFunc)
	if err != nil {
		return nil, err
	}
	rowVals := make([]any, 0)
	rowSeen := make(map[any]struct{})
	colVals := make([]any, 0)
	colSeen := make(map[any]struct{})
	cells := make(map[pivotTuple][]int)
	for i := 0; i < df.nrows; i++ {
		var rv, cv any
		if !indexSeries.IsNull(i) {
			rv = indexSeries.ValueAt(i)
		}
		if !pivotSeries.IsNull(i) {
			cv = pivotSeries.ValueAt(i)
		}
		if _, ok := rowSeen[rv]; !ok {
			rowSeen[rv] = struct{}{}
			rowVals = append(rowVals, rv)
		}
		if _, ok := colSeen[cv]; !ok {
			colSeen[cv] = struct{}{}
			colVals = append(colVals, cv)
		}
		key := pivotTuple{row: rv, column: cv}
		cells[key] = append(cells[key], i)
	}
	firstRow := make(map[any]int, len(rowVals))
	for i := 0; i < df.nrows; i++ {
		var rv any
		if !indexSeries.IsNull(i) {
			rv = indexSeries.ValueAt(i)
		}
		if _, ok := firstRow[rv]; !ok {
			firstRow[rv] = i
		}
	}
	repRows := make([]int, len(rowVals))
	for i, rv := range rowVals {
		repRows[i] = firstRow[rv]
	}
	indexOut := indexSeries.Reorder(repRows)
	indexOut.SetName(indexCol)
	outCols := []*series.Series{indexOut}
	usedNames := map[string]struct{}{indexCol: {}}
	for _, cv := range colVals {
		base := categoryName(cv)
		name := base
		suffix := 1
		for {
			if _, clash := usedNames[name]; !clash {
				break
			}
			name = fmt.Sprintf("%s_%d", base, suffix)
			suffix++
		}
		usedNames[name] = struct{}{}
		vals := make([]float64, len(rowVals))
		nulls := make([]bool, len(rowVals))
		for ri, rv := range rowVals {
			vals[ri] = math.NaN()
			rows, ok := cells[pivotTuple{row: rv, column: cv}]
			if !ok || len(rows) == 0 {
				nulls[ri] = true
				continue
			}
			sub := valueSeries.Reorder(rows)
			res, err := aggr(sub)
			if err != nil {
				return nil, err
			}
			switch x := res.(type) {
			case float64:
				if math.IsNaN(x) {
					nulls[ri] = true
				} else {
					vals[ri] = x
				}
			case int64:
				vals[ri] = float64(x)
			default:
				return nil, fmt.Errorf("godas: pivot aggregation produced unsupported value %T", res)
			}
		}
		col := series.NewFloat64(name, vals)
		copy(col.Nulls(), nulls)
		outCols = append(outCols, col)
	}
	return New(outCols...)
}

func (df *DataFrame) Melt(idVars []string, valueVars []string, varName, valueName string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if varName == "" {
		varName = "variable"
	}
	if valueName == "" {
		valueName = "value"
	}
	if err := df.EnsureColumns(idVars...); err != nil {
		return nil, err
	}
	idSet := make(map[string]struct{}, len(idVars))
	for _, n := range idVars {
		idSet[n] = struct{}{}
		if n == varName || n == valueName {
			return nil, fmt.Errorf("godas: melt id column %q conflicts with output column", n)
		}
	}
	if varName == valueName {
		return nil, fmt.Errorf("godas: melt variable and value names must differ")
	}
	if len(valueVars) == 0 {
		for _, n := range df.ColumnNames() {
			if _, ok := idSet[n]; !ok {
				valueVars = append(valueVars, n)
			}
		}
	}
	if len(valueVars) == 0 {
		return nil, fmt.Errorf("godas: melt requires at least one value column")
	}
	if err := df.EnsureColumns(valueVars...); err != nil {
		return nil, err
	}
	for _, n := range valueVars {
		if _, ok := idSet[n]; ok {
			return nil, fmt.Errorf("godas: column %q cannot be both id and value variable", n)
		}
		if n == varName || n == valueName {
			return nil, fmt.Errorf("godas: melt value column %q conflicts with output column", n)
		}
	}
	total := len(valueVars) * df.nrows
	rowIdx := make([]int, 0, total)
	varData := make([]string, 0, total)
	valData := make([]any, 0, total)
	for _, vn := range valueVars {
		s := df.MustCol(vn)
		for i := 0; i < df.nrows; i++ {
			rowIdx = append(rowIdx, i)
			varData = append(varData, vn)
			if s.IsNull(i) {
				valData = append(valData, nil)
			} else {
				valData = append(valData, s.ValueAt(i))
			}
		}
	}
	outCols := make([]*series.Series, 0, len(idVars)+2)
	for _, n := range idVars {
		idCol := df.MustCol(n).Reorder(rowIdx)
		idCol.SetName(n)
		outCols = append(outCols, idCol)
	}
	outCols = append(outCols, series.NewString(varName, varData))
	valueSeries, err := series.FromValues(valueName, valData)
	if err != nil {
		return nil, fmt.Errorf("godas: melt value column: %w", err)
	}
	outCols = append(outCols, valueSeries)
	return New(outCols...)
}

func (df *DataFrame) MustMelt(idVars []string, valueVars []string, varName, valueName string) *DataFrame {
	out, err := df.Melt(idVars, valueVars, varName, valueName)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Shift(col string, n int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(s.Shift(n).SetName(col))
}

func (df *DataFrame) WithShift(col, newName string, n int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(s.Shift(n).SetName(newName))
}

func (df *DataFrame) Diff(col string, periods int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	d, err := s.Diff(periods)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(d.SetName(col))
}

func (df *DataFrame) WithDiff(col, newName string, periods int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	d, err := s.Diff(periods)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(d.SetName(newName))
}

func (df *DataFrame) CumSum(col string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	c, err := s.CumSum()
	if err != nil {
		return nil, err
	}
	return df.WithColumn(c.SetName(col))
}

func (df *DataFrame) WithCumSum(col, newName string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	c, err := s.CumSum()
	if err != nil {
		return nil, err
	}
	return df.WithColumn(c.SetName(newName))
}

func (df *DataFrame) ReplaceColumn(name string, s *series.Series) (*DataFrame, error) {
	if s == nil {
		return nil, fmt.Errorf("godas: nil replacement series for %q", name)
	}
	if name == "" {
		name = s.Name()
	}
	return df.WithColumn(s.SetName(name))
}

func (df *DataFrame) RollingMean(col string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingMean(window)
	if err != nil {
		return nil, err
	}
	return df.ReplaceColumn(col, r)
}

func (df *DataFrame) RollingStd(col string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingStd(window)
	if err != nil {
		return nil, err
	}
	return df.ReplaceColumn(col, r)
}

func (df *DataFrame) RollingMin(col string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingMin(window)
	if err != nil {
		return nil, err
	}
	return df.ReplaceColumn(col, r)
}

func (df *DataFrame) RollingMax(col string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingMax(window)
	if err != nil {
		return nil, err
	}
	return df.ReplaceColumn(col, r)
}

func (df *DataFrame) RollingSum(col string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingSum(window)
	if err != nil {
		return nil, err
	}
	return df.ReplaceColumn(col, r)
}

func (df *DataFrame) Rank(col string, ascending bool) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	return df.ReplaceColumn(col, s.Rank(ascending))
}

func (df *DataFrame) PercentRank(col string, ascending bool) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	return df.ReplaceColumn(col, s.PercentRank(ascending))
}

func (df *DataFrame) WithRank(col, newName string, ascending bool) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(s.Rank(ascending).SetName(newName))
}

func (df *DataFrame) WithPercentRank(col, newName string, ascending bool) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(s.PercentRank(ascending).SetName(newName))
}

func (df *DataFrame) WithRollingMean(col, newName string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingMean(window)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(r.SetName(newName))
}

func (df *DataFrame) WithRollingStd(col, newName string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingStd(window)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(r.SetName(newName))
}

func (df *DataFrame) WithRollingMin(col, newName string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingMin(window)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(r.SetName(newName))
}

func (df *DataFrame) WithRollingMax(col, newName string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingMax(window)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(r.SetName(newName))
}

func (df *DataFrame) WithRollingSum(col, newName string, window int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	r, err := s.RollingSum(window)
	if err != nil {
		return nil, err
	}
	return df.WithColumn(r.SetName(newName))
}

func (df *DataFrame) MustShift(col string, n int) *DataFrame {
	out, err := df.Shift(col, n)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) MustDiff(col string, periods int) *DataFrame {
	out, err := df.Diff(col, periods)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) MustCumSum(col string) *DataFrame {
	out, err := df.CumSum(col)
	if err != nil {
		panic(err)
	}
	return out
}
