package dataframe

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tc4dy/godas/agg"
	"github.com/tc4dy/godas/series"
)

type GroupedDF struct {
	df            *DataFrame
	keys          []string
	rollingWindow int
	orderCol      string
	orderAsc      bool
	hasOrder      bool
	rolling       bool
}

func (df *DataFrame) GroupBy(keys ...string) *GroupedDF {
	copied := make([]string, len(keys))
	copy(copied, keys)
	return &GroupedDF{df: df, keys: copied}
}

func (df *DataFrame) RollingGroupBy(window int, keys ...string) *GroupedDF {
	copied := make([]string, len(keys))
	copy(copied, keys)
	return &GroupedDF{df: df, keys: copied, rollingWindow: window, rolling: true}
}

func (g *GroupedDF) Rolling(window int) *GroupedDF {
	if g == nil {
		return nil
	}
	copied := *g
	copied.rollingWindow = window
	copied.rolling = true
	return &copied
}

func (g *GroupedDF) OrderBy(col string, ascending ...bool) *GroupedDF {
	if g == nil {
		return nil
	}
	copied := *g
	copied.orderCol = col
	copied.orderAsc = true
	if len(ascending) > 0 {
		copied.orderAsc = ascending[0]
	}
	copied.hasOrder = true
	return &copied
}

func (g *GroupedDF) Keys() []string {
	if g == nil {
		return nil
	}
	out := make([]string, len(g.keys))
	copy(out, g.keys)
	return out
}

func (g *GroupedDF) Ungroup() *DataFrame {
	if g == nil || g.df == nil {
		return nil
	}
	return g.df.Clone()
}

func (g *GroupedDF) validateGrouping() ([]int, error) {
	if g == nil || g.df == nil {
		return nil, fmt.Errorf("godas: nil grouped dataframe")
	}
	seen := make(map[string]struct{}, len(g.keys))
	for _, k := range g.keys {
		if !g.df.HasCol(k) {
			return nil, fmt.Errorf("godas: group-by key %q not found", k)
		}
		if _, dup := seen[k]; dup {
			return nil, fmt.Errorf("godas: duplicate group-by key %q", k)
		}
		seen[k] = struct{}{}
	}
	rows := make([]int, g.df.nrows)
	for i := range rows {
		rows[i] = i
	}
	if g.hasOrder {
		orderSeries, err := g.df.Col(g.orderCol)
		if err != nil {
			return nil, fmt.Errorf("godas: order-by column: %w", err)
		}
		rows = orderSeries.SortedIndices(g.orderAsc)
	}
	return rows, nil
}

type rowGroup struct {
	key  string
	rows []int
	rep  int
}

func encodeGroupKey(df *DataFrame, keys []string, row int) string {
	var b strings.Builder
	for _, k := range keys {
		s := df.MustCol(k)
		if s.IsNull(row) {
			b.WriteString("n|")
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
			b.WriteByte('|')
		case series.Int64:
			b.WriteString("i")
			b.WriteString(strconv.FormatInt(s.RawInts()[row], 10))
			b.WriteByte('|')
		case series.String:
			v := s.RawStrings()[row]
			b.WriteString("s")
			b.WriteString(strconv.Itoa(len(v)))
			b.WriteByte(':')
			b.WriteString(v)
			b.WriteByte('|')
		case series.Bool:
			if s.RawBools()[row] {
				b.WriteString("b1|")
			} else {
				b.WriteString("b0|")
			}
		case series.Time:
			b.WriteString("t")
			b.WriteString(strconv.FormatInt(s.RawTimes()[row].UnixNano(), 10))
			b.WriteByte('|')
		}
	}
	return b.String()
}

func buildRowGroups(df *DataFrame, keys []string, rows []int) []rowGroup {
	if len(keys) == 0 {
		copied := make([]int, len(rows))
		copy(copied, rows)
		rep := -1
		if len(copied) > 0 {
			rep = copied[0]
		}
		return []rowGroup{{rows: copied, rep: rep}}
	}
	if len(rows) == 0 {
		return nil
	}
	groups := make([]rowGroup, 0)
	index := make(map[string]int)
	for _, r := range rows {
		key := encodeGroupKey(df, keys, r)
		idx, ok := index[key]
		if !ok {
			idx = len(groups)
			index[key] = idx
			groups = append(groups, rowGroup{key: key, rep: r})
		}
		groups[idx].rows = append(groups[idx].rows, r)
	}
	return groups
}

func buildSeriesFromAny(name string, dtype series.DType, vals []any) (*series.Series, error) {
	switch dtype {
	case series.Float64:
		data := make([]float64, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				data[i] = math.NaN()
				nulls[i] = true
				continue
			}
			f, err := aggFloat(v)
			if err != nil {
				return nil, fmt.Errorf("godas: aggregation %q: %w", name, err)
			}
			if math.IsNaN(f) {
				data[i] = math.NaN()
				nulls[i] = true
				continue
			}
			data[i] = f
		}
		s := series.NewFloat64(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	case series.Int64:
		data := make([]int64, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				nulls[i] = true
				continue
			}
			cv, err := series.Coerce(series.Int64, v)
			if err != nil {
				return nil, fmt.Errorf("godas: aggregation %q: %w", name, err)
			}
			data[i] = cv.(int64)
		}
		s := series.NewInt64(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	case series.String:
		data := make([]string, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				nulls[i] = true
				continue
			}
			cv, err := series.Coerce(series.String, v)
			if err != nil {
				return nil, fmt.Errorf("godas: aggregation %q: %w", name, err)
			}
			data[i] = cv.(string)
		}
		s := series.NewString(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	case series.Bool:
		data := make([]bool, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				nulls[i] = true
				continue
			}
			cv, err := series.Coerce(series.Bool, v)
			if err != nil {
				return nil, fmt.Errorf("godas: aggregation %q: %w", name, err)
			}
			data[i] = cv.(bool)
		}
		s := series.NewBool(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	case series.Time:
		data := make([]time.Time, len(vals))
		nulls := make([]bool, len(vals))
		for i, v := range vals {
			if v == nil {
				nulls[i] = true
				continue
			}
			cv, err := series.Coerce(series.Time, v)
			if err != nil {
				return nil, fmt.Errorf("godas: aggregation %q: %w", name, err)
			}
			data[i] = cv.(time.Time)
		}
		s := series.NewTime(name, data)
		copy(s.Nulls(), nulls)
		return s, nil
	default:
		return nil, fmt.Errorf("godas: unsupported result dtype %s", dtype)
	}
}

func aggFloat(v any) (float64, error) {
	switch x := v.(type) {
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case int:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case int32:
		return float64(x), nil
	case uint:
		return float64(x), nil
	case uint64:
		return float64(x), nil
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	case time.Time:
		return float64(x.UnixNano()), nil
	default:
		return 0, fmt.Errorf("unsupported numeric value %T", v)
	}
}

type evalEntry struct {
	rep  int
	rows []int
}

func (g *GroupedDF) prepareAggs(aggs []agg.Agg) ([]agg.Agg, map[string][]bool, error) {
	expanded := make([]agg.Agg, 0, len(aggs))
	for _, a := range aggs {
		for _, sub := range a.Expand() {
			if sub.Col() == "" {
				if sub.Kind() != agg.KindCount {
					return nil, nil, fmt.Errorf("godas: aggregation %q is missing a column", sub.Alias())
				}
			} else if !g.df.HasCol(sub.Col()) {
				return nil, nil, fmt.Errorf("godas: aggregation column %q not found", sub.Col())
			}
			if sub.Alias() == "" {
				return nil, nil, fmt.Errorf("godas: aggregation on column %q has empty alias", sub.Col())
			}
			expanded = append(expanded, sub)
		}
	}
	masks := make(map[string][]bool)
	for _, a := range expanded {
		cond := a.Cond()
		if cond == nil {
			continue
		}
		key := cond.String()
		if _, ok := masks[key]; ok {
			continue
		}
		mask, err := cond.Eval(g.df.colMap(), g.df.nrows)
		if err != nil {
			return nil, nil, err
		}
		if len(mask) != g.df.nrows {
			return nil, nil, fmt.Errorf("godas: condition returned %d mask values for %d rows", len(mask), g.df.nrows)
		}
		masks[key] = mask
	}
	return expanded, masks, nil
}

func (g *GroupedDF) evaluateEntries(ctx context.Context, entries []evalEntry, expanded []agg.Agg, masks map[string][]bool) ([][]any, error) {
	results := make([][]any, len(expanded))
	for i := range results {
		results[i] = make([]any, len(entries))
	}
	evalOne := func(gi int) error {
		entry := entries[gi]
		for ai, a := range expanded {
			cond := a.Cond()
			var condMask []bool
			if cond != nil {
				condMask = masks[cond.String()]
			}
			if a.Kind() == agg.KindCount && a.Col() == "" {
				if condMask == nil {
					results[ai][gi] = int64(len(entry.rows))
					continue
				}
				count := 0
				for _, r := range entry.rows {
					if condMask[r] {
						count++
					}
				}
				results[ai][gi] = int64(count)
				continue
			}
			rows := entry.rows
			if condMask != nil {
				filtered := make([]int, 0, len(rows))
				for _, r := range rows {
					if condMask[r] {
						filtered = append(filtered, r)
					}
				}
				rows = filtered
			}
			src := g.df.MustCol(a.Col())
			sub := src.Reorder(rows)
			val, err := a.Evaluate(sub)
			if err != nil {
				return fmt.Errorf("godas: aggregation %q: %w", a.Alias(), err)
			}
			results[ai][gi] = val
		}
		return nil
	}
	if len(entries) == 0 {
		return results, nil
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > len(entries) {
		workers = len(entries)
	}
	if workers <= 1 || len(entries) < 4 {
		for gi := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := evalOne(gi); err != nil {
				return nil, err
			}
		}
		return results, nil
	}
	entryErr := make([]error, len(entries))
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for gi := range jobs {
				if ctx.Err() != nil {
					return
				}
				entryErr[gi] = evalOne(gi)
			}
		}()
	}
	for gi := range entries {
		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return nil, ctx.Err()
		case jobs <- gi:
		}
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, err := range entryErr {
		if err != nil {
			return nil, err
		}
	}
	return results, nil
}

func (g *GroupedDF) Aggregate(aggs ...agg.Agg) (*DataFrame, error) {
	return g.AggregateContext(context.Background(), aggs...)
}

func (g *GroupedDF) AggregateContext(ctx context.Context, aggs ...agg.Agg) (*DataFrame, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if g == nil || g.df == nil {
		return nil, fmt.Errorf("godas: nil grouped dataframe")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if g.rolling && g.rollingWindow < 1 {
		return nil, fmt.Errorf("godas: rolling window must be at least 1, got %d", g.rollingWindow)
	}
	rows, err := g.validateGrouping()
	if err != nil {
		return nil, err
	}
	expanded, masks, err := g.prepareAggs(aggs)
	if err != nil {
		return nil, err
	}
	groups := buildRowGroups(g.df, g.keys, rows)
	entries := make([]evalEntry, 0, len(rows))
	if g.rolling {
		window := g.rollingWindow
		for _, grp := range groups {
			for j := range grp.rows {
				start := j - window + 1
				if start < 0 {
					start = 0
				}
				winRows := make([]int, j-start+1)
				copy(winRows, grp.rows[start:j+1])
				entries = append(entries, evalEntry{rep: grp.rows[j], rows: winRows})
			}
		}
	} else {
		for _, grp := range groups {
			entries = append(entries, evalEntry{rep: grp.rep, rows: grp.rows})
		}
	}
	results, err := g.evaluateEntries(ctx, entries, expanded, masks)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	outCols := make([]*series.Series, 0, len(g.keys)+len(expanded))
	if len(g.keys) > 0 {
		reps := make([]int, len(entries))
		for i, e := range entries {
			reps[i] = e.rep
		}
		for _, k := range g.keys {
			src := g.df.MustCol(k)
			var col *series.Series
			if len(entries) == 0 {
				col = src.Slice(0, 0)
			} else {
				for _, r := range reps {
					if r < 0 {
						return nil, fmt.Errorf("godas: group key %q has no representative row", k)
					}
				}
				col = src.Reorder(reps)
			}
			col.SetName(k)
			outCols = append(outCols, col)
		}
	}
	for ai, a := range expanded {
		var src *series.Series
		if a.Col() != "" {
			src = g.df.MustCol(a.Col())
		}
		dtype := a.ResultDType(src)
		col, err := buildSeriesFromAny(a.Alias(), dtype, results[ai])
		if err != nil {
			return nil, err
		}
		outCols = append(outCols, col)
	}
	return New(outCols...)
}

func (g *GroupedDF) MustAggregate(aggs ...agg.Agg) *DataFrame {
	out, err := g.Aggregate(aggs...)
	if err != nil {
		panic(err)
	}
	return out
}

func (g *GroupedDF) AggregateContextMust(ctx context.Context, aggs ...agg.Agg) *DataFrame {
	out, err := g.AggregateContext(ctx, aggs...)
	if err != nil {
		panic(err)
	}
	return out
}

func (g *GroupedDF) Apply(fn func(*DataFrame) (*DataFrame, error)) (*DataFrame, error) {
	return g.ApplyContext(context.Background(), fn)
}

func (g *GroupedDF) ApplyContext(ctx context.Context, fn func(*DataFrame) (*DataFrame, error)) (*DataFrame, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if g == nil || g.df == nil {
		return nil, fmt.Errorf("godas: nil grouped dataframe")
	}
	if fn == nil {
		return nil, fmt.Errorf("godas: apply function cannot be nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := g.validateGrouping()
	if err != nil {
		return nil, err
	}
	if len(g.keys) == 0 {
		res, err := fn(g.df)
		if err != nil {
			return nil, err
		}
		if res == nil {
			return nil, fmt.Errorf("godas: group apply returned nil dataframe")
		}
		return res, nil
	}
	groups := buildRowGroups(g.df, g.keys, rows)
	if len(groups) == 0 {
		return New()
	}
	var acc *DataFrame
	for _, grp := range groups {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sub, err := subsetByRows(g.df, grp.rows)
		if err != nil {
			return nil, err
		}
		res, err := fn(sub)
		if err != nil {
			return nil, err
		}
		if res == nil {
			return nil, fmt.Errorf("godas: group apply returned nil dataframe")
		}
		if err := res.Validate(); err != nil {
			return nil, fmt.Errorf("godas: group apply result invalid: %w", err)
		}
		keyCols := make([]*series.Series, 0, len(g.keys))
		for _, k := range g.keys {
			if res.HasCol(k) {
				continue
			}
			idxs := make([]int, res.NRows())
			for i := range idxs {
				idxs[i] = grp.rep
			}
			keyCol := g.df.MustCol(k).Reorder(idxs)
			keyCol.SetName(k)
			keyCols = append(keyCols, keyCol)
		}
		if len(keyCols) > 0 {
			combined := make([]*series.Series, 0, len(keyCols)+res.NCols())
			combined = append(combined, keyCols...)
			combined = append(combined, res.cols...)
			res, err = New(combined...)
			if err != nil {
				return nil, err
			}
		}
		if acc == nil {
			acc = res
			continue
		}
		acc, err = acc.Append(res)
		if err != nil {
			return nil, err
		}
	}
	if acc == nil {
		return New()
	}
	return acc, nil
}

func (g *GroupedDF) MustApply(fn func(*DataFrame) (*DataFrame, error)) *DataFrame {
	out, err := g.Apply(fn)
	if err != nil {
		panic(err)
	}
	return out
}
