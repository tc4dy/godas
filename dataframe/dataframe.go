package dataframe

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/tc4dy/godas/agg"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/series"
	"github.com/tc4dy/godas/stats"
)

type DataFrame struct {
	cols   []*series.Series
	colIdx map[string]int
	nrows  int
}

func New(cols ...*series.Series) (*DataFrame, error) {
	if len(cols) == 0 {
		return &DataFrame{colIdx: make(map[string]int)}, nil
	}
	for i, c := range cols {
		if c == nil {
			return nil, fmt.Errorf("godas: column %d is nil", i)
		}
	}
	n := cols[0].Len()
	for _, c := range cols[1:] {
		if c.Len() != n {
			return nil, fmt.Errorf("godas: column length mismatch: %d vs %d", n, c.Len())
		}
	}
	idx := make(map[string]int, len(cols))
	for i, c := range cols {
		if c.Name() == "" {
			return nil, fmt.Errorf("godas: column %d has empty name", i)
		}
		if _, dup := idx[c.Name()]; dup {
			return nil, fmt.Errorf("godas: duplicate column name %q", c.Name())
		}
		idx[c.Name()] = i
	}
	copied := make([]*series.Series, len(cols))
	copy(copied, cols)
	return &DataFrame{cols: copied, colIdx: idx, nrows: n}, nil
}

func (df *DataFrame) NRows() int { return df.nrows }
func (df *DataFrame) NCols() int { return len(df.cols) }

func (df *DataFrame) ColumnNames() []string {
	names := make([]string, len(df.cols))
	for i, c := range df.cols {
		names[i] = c.Name()
	}
	return names
}

func (df *DataFrame) ColumnAt(i int) (*series.Series, error) {
	if i < 0 || i >= len(df.cols) {
		return nil, fmt.Errorf("godas: column index %d out of bounds for %d columns", i, len(df.cols))
	}
	return df.cols[i], nil
}

func (df *DataFrame) Col(name string) (*series.Series, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	i, ok := df.colIdx[name]
	if !ok {
		return nil, fmt.Errorf("godas: column %q not found", name)
	}
	return df.cols[i], nil
}

func (df *DataFrame) MustCol(name string) *series.Series {
	s, err := df.Col(name)
	if err != nil {
		panic(err)
	}
	return s
}

func (df *DataFrame) HasCol(name string) bool {
	if df == nil {
		return false
	}
	_, ok := df.colIdx[name]
	return ok
}

func (df *DataFrame) EnsureColumns(names ...string) error {
	for _, n := range names {
		if !df.HasCol(n) {
			return fmt.Errorf("godas: column %q not found", n)
		}
	}
	return nil
}

func (df *DataFrame) colMap() map[string]*series.Series {
	m := make(map[string]*series.Series, len(df.cols))
	for _, c := range df.cols {
		m[c.Name()] = c
	}
	return m
}

func (df *DataFrame) Row(i int) (map[string]any, error) {
	if i < 0 || i >= df.nrows {
		return nil, fmt.Errorf("godas: row %d out of bounds for %d rows", i, df.nrows)
	}
	rec := make(map[string]any, len(df.cols))
	for _, c := range df.cols {
		rec[c.Name()] = c.ValueAt(i)
	}
	return rec, nil
}

func (df *DataFrame) Filter(e expr.Expr) (*DataFrame, error) {
	return df.FilterContext(context.Background(), e)
}

func (df *DataFrame) FilterContext(ctx context.Context, e expr.Expr) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if e == nil {
		return nil, fmt.Errorf("godas: nil filter expression")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mask, err := e.Eval(df.colMap(), df.nrows)
	if err != nil {
		return nil, err
	}
	if len(mask) != df.nrows {
		return nil, fmt.Errorf("godas: filter expression returned %d mask values for %d rows", len(mask), df.nrows)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	newCols, err := filterColumns(ctx, df.cols, mask)
	if err != nil {
		return nil, err
	}
	return New(newCols...)
}

func (df *DataFrame) MustFilter(e expr.Expr) *DataFrame {
	out, err := df.Filter(e)
	if err != nil {
		panic(err)
	}
	return out
}

func filterColumns(ctx context.Context, cols []*series.Series, mask []bool) ([]*series.Series, error) {
	out := make([]*series.Series, len(cols))
	if len(cols) == 0 {
		return out, nil
	}
	if len(cols) == 1 || len(mask) < 50000 {
		for i, c := range cols {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			out[i] = c.Filter(mask)
		}
		return out, nil
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > len(cols) {
		workers = len(cols)
	}
	if workers < 1 {
		workers = 1
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := range jobs {
				out[i] = cols[i].Filter(mask)
			}
		}()
	}
	for i := range cols {
		if err := ctx.Err(); err != nil {
			close(jobs)
			wg.Wait()
			return nil, err
		}
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func reorderColumns(ctx context.Context, cols []*series.Series, indices []int) ([]*series.Series, error) {
	out := make([]*series.Series, len(cols))
	if len(cols) == 0 {
		return out, nil
	}
	if len(cols) == 1 || len(indices) < 50000 {
		for i, c := range cols {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			out[i] = c.Reorder(indices)
		}
		return out, nil
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > len(cols) {
		workers = len(cols)
	}
	if workers < 1 {
		workers = 1
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := range jobs {
				out[i] = cols[i].Reorder(indices)
			}
		}()
	}
	for i := range cols {
		if err := ctx.Err(); err != nil {
			close(jobs)
			wg.Wait()
			return nil, err
		}
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (df *DataFrame) Select(names ...string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if len(names) == 0 {
		return New()
	}
	cols := make([]*series.Series, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, n := range names {
		if _, dup := seen[n]; dup {
			return nil, fmt.Errorf("godas: duplicate column %q in selection", n)
		}
		seen[n] = struct{}{}
		s, err := df.Col(n)
		if err != nil {
			return nil, err
		}
		cols = append(cols, s)
	}
	return New(cols...)
}

func (df *DataFrame) WithColumns(names ...string) (*DataFrame, error) {
	return df.Select(names...)
}

func (df *DataFrame) MustSelect(names ...string) *DataFrame {
	out, err := df.Select(names...)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Drop(names ...string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if len(names) == 0 {
		return df.Clone(), nil
	}
	drop := make(map[string]struct{}, len(names))
	for _, n := range names {
		if !df.HasCol(n) {
			return nil, fmt.Errorf("godas: column %q not found", n)
		}
		drop[n] = struct{}{}
	}
	cols := make([]*series.Series, 0, len(df.cols))
	for _, c := range df.cols {
		if _, ok := drop[c.Name()]; !ok {
			cols = append(cols, c)
		}
	}
	return New(cols...)
}

func (df *DataFrame) DropMany(names ...string) (*DataFrame, error) {
	return df.Drop(names...)
}

func (df *DataFrame) DropByPrefix(prefixes ...string) (*DataFrame, error) {
	if len(prefixes) == 0 {
		return df.Clone(), nil
	}
	cols := make([]*series.Series, 0, len(df.cols))
	for _, c := range df.cols {
		matched := false
		for _, p := range prefixes {
			if p != "" && strings.HasPrefix(c.Name(), p) {
				matched = true
				break
			}
		}
		if !matched {
			cols = append(cols, c)
		}
	}
	return New(cols...)
}

func (df *DataFrame) MustDrop(names ...string) *DataFrame {
	out, err := df.Drop(names...)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) WithColumn(s *series.Series) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if s == nil {
		return nil, fmt.Errorf("godas: cannot add nil column")
	}
	if len(df.cols) > 0 && s.Len() != df.nrows {
		return nil, fmt.Errorf("godas: column length %d does not match dataframe rows %d", s.Len(), df.nrows)
	}
	if len(df.cols) == 0 && df.nrows > 0 && s.Len() != df.nrows {
		return nil, fmt.Errorf("godas: column length %d does not match dataframe rows %d", s.Len(), df.nrows)
	}
	newCols := make([]*series.Series, len(df.cols))
	copy(newCols, df.cols)
	if i, ok := df.colIdx[s.Name()]; ok {
		newCols[i] = s
	} else {
		newCols = append(newCols, s)
	}
	return New(newCols...)
}

func (df *DataFrame) MustWithColumn(s *series.Series) *DataFrame {
	out, err := df.WithColumn(s)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Rename(oldName, newName string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	i, ok := df.colIdx[oldName]
	if !ok {
		return nil, fmt.Errorf("godas: column %q not found", oldName)
	}
	if newName == "" {
		return nil, fmt.Errorf("godas: new column name cannot be empty")
	}
	if oldName == newName {
		return df.Clone(), nil
	}
	if _, exists := df.colIdx[newName]; exists {
		return nil, fmt.Errorf("godas: column %q already exists", newName)
	}
	newCols := make([]*series.Series, len(df.cols))
	copy(newCols, df.cols)
	newCols[i] = df.cols[i].Clone().SetName(newName)
	return New(newCols...)
}

func (df *DataFrame) RenameAll(mapping map[string]string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if len(mapping) == 0 {
		return df.Clone(), nil
	}
	for oldName, newName := range mapping {
		if !df.HasCol(oldName) {
			return nil, fmt.Errorf("godas: column %q not found", oldName)
		}
		if newName == "" {
			return nil, fmt.Errorf("godas: new name for column %q cannot be empty", oldName)
		}
	}
	newCols := make([]*series.Series, len(df.cols))
	seen := make(map[string]string, len(df.cols))
	for i, c := range df.cols {
		name := c.Name()
		if mapped, ok := mapping[name]; ok {
			name = mapped
		}
		if prev, dup := seen[name]; dup {
			return nil, fmt.Errorf("godas: rename conflict: columns %q and %q both become %q", prev, c.Name(), name)
		}
		seen[name] = c.Name()
		if name == c.Name() {
			newCols[i] = c
		} else {
			newCols[i] = c.Clone().SetName(name)
		}
	}
	return New(newCols...)
}

func (df *DataFrame) ReorderColumns(names ...string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if len(names) == 0 {
		return df.Clone(), nil
	}
	seen := make(map[string]struct{}, len(names))
	cols := make([]*series.Series, 0, len(df.cols))
	for _, n := range names {
		if _, dup := seen[n]; dup {
			return nil, fmt.Errorf("godas: duplicate column %q in reorder", n)
		}
		seen[n] = struct{}{}
		s, err := df.Col(n)
		if err != nil {
			return nil, err
		}
		cols = append(cols, s)
	}
	for _, c := range df.cols {
		if _, ok := seen[c.Name()]; !ok {
			cols = append(cols, c)
		}
	}
	return New(cols...)
}

func (df *DataFrame) Sort(col string, ascending bool) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	indices := s.SortedIndices(ascending)
	newCols, err := reorderColumns(context.Background(), df.cols, indices)
	if err != nil {
		return nil, err
	}
	return New(newCols...)
}

func (df *DataFrame) SortBy(keys ...string) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if len(keys)%2 != 0 {
		return nil, fmt.Errorf("godas: SortBy expects column/direction pairs, got %d arguments", len(keys))
	}
	if len(keys) == 0 {
		return df.Clone(), nil
	}
	type keySpec struct {
		src       *series.Series
		ascending bool
	}
	specs := make([]keySpec, 0, len(keys)/2)
	for i := 0; i < len(keys); i += 2 {
		name := keys[i]
		dir := strings.ToLower(strings.TrimSpace(keys[i+1]))
		asc := true
		switch dir {
		case "asc", "ascending":
			asc = true
		case "desc", "descending":
			asc = false
		default:
			return nil, fmt.Errorf("godas: invalid sort direction %q for column %q", keys[i+1], name)
		}
		s, err := df.Col(name)
		if err != nil {
			return nil, err
		}
		specs = append(specs, keySpec{src: s, ascending: asc})
	}
	idx := make([]int, df.nrows)
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		ia, ib := idx[a], idx[b]
		for _, sp := range specs {
			na, nb := sp.src.IsNull(ia), sp.src.IsNull(ib)
			if na || nb {
				if na && nb {
					continue
				}
				return !na && nb
			}
			cmp := sp.src.Compare(ia, ib)
			if cmp == 0 {
				continue
			}
			if sp.ascending {
				return cmp < 0
			}
			return cmp > 0
		}
		return false
	})
	newCols, err := reorderColumns(context.Background(), df.cols, idx)
	if err != nil {
		return nil, err
	}
	return New(newCols...)
}

func (df *DataFrame) MustSort(col string, ascending bool) *DataFrame {
	out, err := df.Sort(col, ascending)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) MustSortBy(keys ...string) *DataFrame {
	out, err := df.SortBy(keys...)
	if err != nil {
		panic(err)
	}
	return out
}

func (df *DataFrame) Head(n int) *DataFrame {
	if df == nil {
		return nil
	}
	if n < 0 {
		n = df.nrows + n
		if n < 0 {
			n = 0
		}
	}
	if n >= df.nrows {
		return df
	}
	newCols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		newCols[i] = c.Slice(0, n)
	}
	out, _ := New(newCols...)
	return out
}

func (df *DataFrame) Tail(n int) *DataFrame {
	if df == nil {
		return nil
	}
	if n < 0 {
		drop := -n
		if drop > df.nrows {
			drop = df.nrows
		}
		n = df.nrows - drop
	}
	if n <= 0 {
		newCols := make([]*series.Series, len(df.cols))
		for i, c := range df.cols {
			newCols[i] = c.Slice(0, 0)
		}
		out, _ := New(newCols...)
		return out
	}
	if n >= df.nrows {
		return df
	}
	start := df.nrows - n
	newCols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		newCols[i] = c.Slice(start, df.nrows)
	}
	out, _ := New(newCols...)
	return out
}

func (df *DataFrame) Slice(start, end int) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if start < 0 || end > df.nrows || start > end {
		return nil, fmt.Errorf("godas: slice [%d:%d] out of bounds for %d rows", start, end, df.nrows)
	}
	newCols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		newCols[i] = c.Slice(start, end)
	}
	return New(newCols...)
}

func (df *DataFrame) Append(other *DataFrame) (*DataFrame, error) {
	if df == nil || other == nil {
		return nil, fmt.Errorf("godas: cannot append nil dataframe")
	}
	if len(df.cols) != len(other.cols) {
		return nil, fmt.Errorf("godas: column count mismatch: %d vs %d", len(df.cols), len(other.cols))
	}
	newCols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		oc, err := other.Col(c.Name())
		if err != nil {
			return nil, err
		}
		merged, err := c.Append(oc)
		if err != nil {
			return nil, err
		}
		newCols[i] = merged
	}
	return New(newCols...)
}

func (df *DataFrame) Concat(others ...*DataFrame) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	out := df
	var err error
	for _, other := range others {
		out, err = out.Append(other)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func dataFrameFromColsIfNeeded(df *DataFrame) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	return df, nil
}

func subsetByRows(df *DataFrame, rows []int) (*DataFrame, error) {
	if _, err := dataFrameFromColsIfNeeded(df); err != nil {
		return nil, err
	}
	cols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		cols[i] = c.Reorder(rows)
	}
	return New(cols...)
}

func (df *DataFrame) Clone() *DataFrame {
	if df == nil {
		return nil
	}
	newCols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		newCols[i] = c.Clone()
	}
	out, _ := New(newCols...)
	return out
}

func (df *DataFrame) Shape() (int, int) {
	if df == nil {
		return 0, 0
	}
	return df.nrows, len(df.cols)
}

func (df *DataFrame) DTypes() map[string]series.DType {
	m := make(map[string]series.DType, len(df.cols))
	for _, c := range df.cols {
		m[c.Name()] = c.DType()
	}
	return m
}

func (df *DataFrame) Describe() map[string]*stats.Summary {
	result := make(map[string]*stats.Summary, len(df.cols))
	for _, c := range df.cols {
		result[c.Name()] = stats.Describe(c)
	}
	return result
}

func (df *DataFrame) ValueCounts(col string) ([]stats.ValueCount, error) {
	s, err := df.Col(col)
	if err != nil {
		return nil, err
	}
	return stats.ValueCounts(s), nil
}

func (df *DataFrame) Validate() error {
	if df == nil {
		return fmt.Errorf("godas: nil dataframe")
	}
	seen := make(map[string]struct{}, len(df.cols))
	for i, c := range df.cols {
		if c == nil {
			return fmt.Errorf("godas: column %d is nil", i)
		}
		if c.Name() == "" {
			return fmt.Errorf("godas: column %d has empty name", i)
		}
		if _, dup := seen[c.Name()]; dup {
			return fmt.Errorf("godas: duplicate column name %q", c.Name())
		}
		seen[c.Name()] = struct{}{}
		if c.Len() != df.nrows {
			return fmt.Errorf("godas: column %q length %d does not match dataframe rows %d", c.Name(), c.Len(), df.nrows)
		}
	}
	if len(df.cols) == 0 && df.nrows != 0 {
		return fmt.Errorf("godas: dataframe has %d rows but no columns", df.nrows)
	}
	if len(df.cols) > 0 && len(df.colIdx) != len(df.cols) {
		return fmt.Errorf("godas: dataframe column index is inconsistent")
	}
	return nil
}

func (df *DataFrame) Cast(col string, target series.DType) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	i, ok := df.colIdx[col]
	if !ok {
		return nil, fmt.Errorf("godas: column %q not found", col)
	}
	casted, err := df.cols[i].Cast(target)
	if err != nil {
		return nil, err
	}
	newCols := make([]*series.Series, len(df.cols))
	copy(newCols, df.cols)
	newCols[i] = casted
	return New(newCols...)
}

func (df *DataFrame) CastAll(target series.DType) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	newCols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		casted, err := c.Cast(target)
		if err != nil {
			return nil, err
		}
		newCols[i] = casted
	}
	return New(newCols...)
}

func (df *DataFrame) CastColumns(targets map[string]series.DType) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	newCols := make([]*series.Series, len(df.cols))
	for i, c := range df.cols {
		if target, ok := targets[c.Name()]; ok {
			casted, err := c.Cast(target)
			if err != nil {
				return nil, err
			}
			newCols[i] = casted
			continue
		}
		newCols[i] = c
	}
	return New(newCols...)
}

func (df *DataFrame) Sample(n int, seed ...int64) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if n < 0 {
		return nil, fmt.Errorf("godas: sample size cannot be negative")
	}
	if n >= df.nrows {
		return df.Clone(), nil
	}
	var rng *rand.Rand
	if len(seed) > 0 {
		rng = rand.New(rand.NewSource(seed[0]))
	} else {
		rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	order := rng.Perm(df.nrows)[:n]
	sort.Ints(order)
	return subsetByRows(df, order)
}

func (df *DataFrame) SampleWithSeed(n int, seed int64) (*DataFrame, error) {
	return df.Sample(n, seed)
}

func (df *DataFrame) StratifiedSample(n int, strataCol string, seed ...int64) (*DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas: nil dataframe")
	}
	if n < 0 {
		return nil, fmt.Errorf("godas: sample size cannot be negative")
	}
	s, err := df.Col(strataCol)
	if err != nil {
		return nil, err
	}
	if n >= df.nrows {
		return df.Clone(), nil
	}
	if df.nrows == 0 || n == 0 {
		empty, err := df.Slice(0, 0)
		return empty, err
	}
	var rng *rand.Rand
	if len(seed) > 0 {
		rng = rand.New(rand.NewSource(seed[0]))
	} else {
		rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	type group struct {
		key  any
		rows []int
	}
	order := make([]group, 0)
	lookup := make(map[any]int)
	for i := 0; i < df.nrows; i++ {
		var key any
		if s.IsNull(i) {
			key = nil
		} else {
			key = s.ValueAt(i)
		}
		idx, ok := lookup[key]
		if !ok {
			idx = len(order)
			lookup[key] = idx
			order = append(order, group{key: key})
		}
		order[idx].rows = append(order[idx].rows, i)
	}
	alloc := make([]int, len(order))
	type remainder struct {
		idx int
		rem float64
	}
	rems := make([]remainder, len(order))
	total := 0
	for i, g := range order {
		exact := float64(n) * float64(len(g.rows)) / float64(df.nrows)
		base := int(math.Floor(exact))
		if base > len(g.rows) {
			base = len(g.rows)
		}
		alloc[i] = base
		total += base
		rems[i] = remainder{idx: i, rem: exact - float64(base)}
		if len(g.rows) == 0 {
			rems[i].rem = -1
		}
	}
	sort.SliceStable(rems, func(i, j int) bool {
		if rems[i].rem != rems[j].rem {
			return rems[i].rem > rems[j].rem
		}
		return rems[i].idx < rems[j].idx
	})
	for total < n {
		progressed := false
		for _, r := range rems {
			if total >= n {
				break
			}
			if alloc[r.idx] < len(order[r.idx].rows) {
				alloc[r.idx]++
				total++
				progressed = true
			}
		}
		if !progressed {
			break
		}
	}
	selected := make([]int, 0, n)
	for i, g := range order {
		k := alloc[i]
		if k <= 0 {
			continue
		}
		perm := rng.Perm(len(g.rows))[:k]
		picked := make([]int, k)
		for j, p := range perm {
			picked[j] = g.rows[p]
		}
		sort.Ints(picked)
		selected = append(selected, picked...)
	}
	sort.Ints(selected)
	return subsetByRows(df, selected)
}

func (df *DataFrame) Print() {
	df.Fprint(os.Stdout)
}

func (df *DataFrame) Fprint(w io.Writer) {
	if df == nil {
		return
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	header := strings.Join(df.ColumnNames(), "\t")
	fmt.Fprintln(tw, header)
	sep := make([]string, len(df.cols))
	for i, c := range df.cols {
		n := len(c.Name())
		if n < 1 {
			n = 1
		}
		sep[i] = strings.Repeat("-", n)
	}
	fmt.Fprintln(tw, strings.Join(sep, "\t"))
	rowLimit := df.nrows
	if rowLimit > 50 {
		rowLimit = 50
	}
	for row := 0; row < rowLimit; row++ {
		parts := make([]string, len(df.cols))
		for ci, c := range df.cols {
			parts[ci] = c.StringAt(row)
		}
		fmt.Fprintln(tw, strings.Join(parts, "\t"))
	}
	if df.nrows > 50 {
		fmt.Fprintf(tw, "... %d more rows\n", df.nrows-50)
	}
	tw.Flush()
	fmt.Fprintf(w, "\n[%d rows x %d cols]\n", df.nrows, len(df.cols))
}

func (df *DataFrame) Aggregate(aggs ...agg.Agg) (*DataFrame, error) {
	g := df.GroupBy()
	return g.Aggregate(aggs...)
}

func (df *DataFrame) AggregateContext(ctx context.Context, aggs ...agg.Agg) (*DataFrame, error) {
	g := df.GroupBy()
	return g.AggregateContext(ctx, aggs...)
}

func (df *DataFrame) MustAggregate(aggs ...agg.Agg) *DataFrame {
	out, err := df.Aggregate(aggs...)
	if err != nil {
		panic(err)
	}
	return out
}
