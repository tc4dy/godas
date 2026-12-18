package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
	"github.com/tc4dy/godas/agg"
	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/series"
)

type selectItem struct {
	star     bool
	column   string
	alias    string
	isAgg    bool
	agg      agg.Agg
	aggName  string
	display  string
	quantile float64
}

func NewSQLCmd() *cobra.Command {
	var file, format, query string
	cmd := &cobra.Command{
		Use:   "sql [query]",
		Short: "Run a SQL-style query against a file",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			q := query
			if len(args) == 1 {
				q = args[0]
			}
			if strings.TrimSpace(q) == "" {
				return fmt.Errorf("godas sql: query is required")
			}
			parsed, err := parseSQL(q)
			if err != nil {
				return err
			}
			path := file
			if path == "" {
				path = parsed.table
			}
			if path == "" {
				return fmt.Errorf("godas sql: provide --file or a FROM table")
			}
			df, err := loadData(path, format)
			if err != nil {
				return err
			}
			out, err := executeSQL(df, parsed)
			if err != nil {
				return err
			}
			return emit(cmd, out)
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.Flags().StringVarP(&query, "query", "q", "", "SQL query")
	return cmd
}

type sqlQuery struct {
	items   []selectItem
	table   string
	where   expr.Expr
	groupBy []string
	orderBy []string
	limit   int
}

func normalizeWS(s string) string {
	var b strings.Builder
	inQuote := byte(0)
	space := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQuote != 0 {
			b.WriteByte(c)
			if c == inQuote {
				inQuote = 0
			}
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			inQuote = c
			if space && b.Len() > 0 {
				b.WriteByte(' ')
			}
			space = false
			b.WriteByte(c)
			continue
		}
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			space = true
			continue
		}
		if space && b.Len() > 0 {
			b.WriteByte(' ')
		}
		space = false
		b.WriteByte(c)
	}
	return strings.TrimSpace(b.String())
}

func findClause(s string, keywords ...string) (int, string) {
	upper := strings.ToUpper(s)
	depth := 0
	quote := byte(0)
	bestIdx := -1
	bestWord := ""
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
			continue
		}
		if c == '(' {
			depth++
			continue
		}
		if c == ')' {
			if depth > 0 {
				depth--
			}
			continue
		}
		if depth != 0 {
			continue
		}
		for _, kw := range keywords {
			up := strings.ToUpper(kw)
			if strings.HasPrefix(upper[i:], up) {
				beforeOK := i == 0 || !isWordByte(upper[i-1])
				after := i + len(up)
				afterOK := after >= len(s) || !isWordByte(upper[after])
				if beforeOK && afterOK && (bestIdx < 0 || i < bestIdx) {
					bestIdx = i
					bestWord = kw
				}
			}
		}
	}
	return bestIdx, bestWord
}

func parseSQL(q string) (*sqlQuery, error) {
	s := normalizeWS(q)
	if !strings.HasPrefix(strings.ToUpper(s), "SELECT ") {
		return nil, fmt.Errorf("godas sql: only SELECT queries are supported")
	}
	rest := strings.TrimSpace(s[len("SELECT "):])
	fromIdx, _ := findClause(rest, "FROM")
	if fromIdx <= 0 {
		return nil, fmt.Errorf("godas sql: missing FROM clause")
	}
	selectPart := strings.TrimSpace(rest[:fromIdx])
	afterFrom := strings.TrimSpace(rest[fromIdx+len("FROM"):])
	clauseNames := []string{"WHERE", "GROUP BY", "ORDER BY", "LIMIT"}
	whereIdx, whereKw := findClause(afterFrom, clauseNames...)
	firstClause := len(afterFrom)
	firstKw := ""
	if whereIdx >= 0 {
		firstClause = whereIdx
		firstKw = whereKw
	}
	table := strings.TrimSpace(afterFrom[:firstClause])
	table = strings.Trim(table, "`\"")
	if fields := strings.Fields(table); len(fields) > 0 {
		table = fields[0]
	}
	clauses := map[string]string{}
	cur := ""
	if firstClause < len(afterFrom) {
		cur = afterFrom[firstClause:]
	}
	curKw := firstKw
	for curKw != "" {
		part := strings.TrimSpace(cur)
		for strings.HasPrefix(part, curKw) {
			part = strings.TrimSpace(part[len(curKw):])
		}
		best := -1
		bestKw := ""
		for _, kw := range clauseNames {
			idx, matched := findClause(part, kw)
			if idx >= 0 && (best < 0 || idx < best) {
				best = idx
				bestKw = matched
			}
		}
		if best < 0 {
			clauses[curKw] = strings.TrimSpace(part)
			break
		}
		clauses[curKw] = strings.TrimSpace(part[:best])
		cur = strings.TrimSpace(part[best+len(bestKw):])
		curKw = bestKw
	}
	parsed := &sqlQuery{table: table, limit: -1}
	items, err := parseSelectItems(selectPart)
	if err != nil {
		return nil, err
	}
	parsed.items = items
	if w, ok := clauses["WHERE"]; ok && w != "" {
		e := parseExpr(w)
		if e == nil {
			return nil, fmt.Errorf("godas sql: invalid WHERE condition %q", w)
		}
		parsed.where = e
	}
	if g, ok := clauses["GROUP BY"]; ok {
		parsed.groupBy = splitCommaTop(g)
	}
	if o, ok := clauses["ORDER BY"]; ok {
		parsed.orderBy = splitCommaTop(o)
	}
	if l, ok := clauses["LIMIT"]; ok && l != "" {
		n, err := strconv.Atoi(strings.TrimSpace(l))
		if err != nil || n < 0 {
			return nil, fmt.Errorf("godas sql: invalid LIMIT %q", l)
		}
		parsed.limit = n
	}
	return parsed, nil
}

func splitCommaTop(s string) []string {
	var out []string
	start := 0
	depth := 0
	quote := byte(0)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				out = append(out, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	last := strings.TrimSpace(s[start:])
	if last != "" {
		out = append(out, last)
	}
	return out
}

func cleanIdent(s string) string {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "`\"")
	if i := strings.LastIndex(s, "."); i >= 0 {
		s = s[i+1:]
	}
	return s
}

func parseSelectItems(part string) ([]selectItem, error) {
	rawItems := splitCommaTop(part)
	if len(rawItems) == 0 {
		return nil, fmt.Errorf("godas sql: empty SELECT list")
	}
	out := make([]selectItem, 0, len(rawItems))
	for _, raw := range rawItems {
		item, err := parseSelectItem(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

func parseAlias(s string) (string, string) {
	trimmed := strings.TrimSpace(s)
	upper := strings.ToUpper(trimmed)
	if idx := strings.LastIndex(upper, " AS "); idx >= 0 {
		exprPart := strings.TrimSpace(trimmed[:idx])
		alias := cleanIdent(strings.TrimSpace(trimmed[idx+4:]))
		return exprPart, alias
	}
	return trimmed, ""
}

func parseSelectItem(raw string) (selectItem, error) {
	raw = strings.TrimSpace(raw)
	if raw == "*" || raw == "t.*" {
		return selectItem{star: true}, nil
	}
	exprPart, alias := parseAlias(raw)
	upper := strings.ToUpper(exprPart)
	if open := strings.Index(exprPart, "("); open > 0 && strings.HasSuffix(strings.TrimSpace(exprPart), ")") {
		fn := strings.ToLower(strings.TrimSpace(exprPart[:open]))
		closeIdx := strings.LastIndex(exprPart, ")")
		argStr := strings.TrimSpace(exprPart[open+1 : closeIdx])
		args := splitCommaTop(argStr)
		item := selectItem{alias: alias}
		if len(args) == 0 {
			return item, fmt.Errorf("godas sql: missing argument to %s", fn)
		}
		argCol := cleanIdent(args[0])
		if strings.TrimSpace(args[0]) == "*" {
			argCol = ""
		}
		item.isAgg = true
		switch fn {
		case "sum":
			item.agg = agg.Sum(argCol)
		case "count":
			if strings.TrimSpace(args[0]) == "*" {
				item.agg = agg.Count("")
			} else {
				item.agg = agg.Count(argCol)
			}
		case "mean", "avg":
			item.agg = agg.Mean(argCol)
		case "min":
			item.agg = agg.Min(argCol)
		case "max":
			item.agg = agg.Max(argCol)
		case "std":
			item.agg = agg.Std(argCol)
		case "var", "variance":
			item.agg = agg.Var(argCol)
		case "median":
			item.agg = agg.Median(argCol)
		case "product", "prod":
			item.agg = agg.Product(argCol)
		case "first":
			item.agg = agg.First(argCol)
		case "last":
			item.agg = agg.Last(argCol)
		case "mode":
			item.agg = agg.Mode(argCol)
		case "argmin":
			item.agg = agg.ArgMin(argCol)
		case "argmax":
			item.agg = agg.ArgMax(argCol)
		case "count_distinct", "distinct":
			item.agg = agg.CountDistinct(argCol)
		case "quantile":
			q := 0.5
			if len(args) > 1 {
				v, err := strconv.ParseFloat(strings.TrimSpace(args[1]), 64)
				if err != nil {
					return item, fmt.Errorf("godas sql: invalid quantile %q", args[1])
				}
				q = v
			}
			item.agg = agg.Quantile(argCol, q)
		default:
			return item, fmt.Errorf("godas sql: unsupported function %s", fn)
		}
		item.column = argCol
		item.aggName = item.agg.Alias()
		if item.alias != "" {
			item.agg = item.agg.As(item.alias)
		}
		item.display = item.alias
		if item.display == "" {
			item.display = item.agg.Alias()
		}
		if fn == "count" && item.alias == "" && strings.TrimSpace(args[0]) == "*" {
			item.display = "count"
		}
		_ = upper
		return item, nil
	}
	col := cleanIdent(exprPart)
	if col == "" {
		return selectItem{}, fmt.Errorf("godas sql: invalid select item %q", raw)
	}
	display := alias
	if display == "" {
		if fields := strings.Fields(exprPart); len(fields) > 1 {
			display = cleanIdent(fields[len(fields)-1])
		} else {
			display = col
		}
	}
	return selectItem{column: col, alias: alias, display: display}, nil
}

func executeSQL(df *dataframe.DataFrame, q *sqlQuery) (*dataframe.DataFrame, error) {
	if df == nil {
		return nil, fmt.Errorf("godas sql: nil dataframe")
	}
	if err := df.EnsureColumns(q.groupBy...); err != nil {
		return nil, err
	}
	items := make([]selectItem, 0, len(q.items))
	for _, it := range q.items {
		if it.star {
			for _, name := range df.ColumnNames() {
				items = append(items, selectItem{column: name, display: name})
			}
			continue
		}
		if !it.isAgg && !df.HasCol(it.column) {
			return nil, fmt.Errorf("godas sql: column %q not found", it.column)
		}
		if it.isAgg && it.column != "" && !df.HasCol(it.column) {
			return nil, fmt.Errorf("godas sql: column %q not found", it.column)
		}
		items = append(items, it)
	}
	hasAgg := false
	for _, it := range items {
		if it.isAgg {
			hasAgg = true
			break
		}
	}
	if q.where != nil {
		filtered, err := df.Filter(q.where)
		if err != nil {
			return nil, fmt.Errorf("godas sql: where: %w", err)
		}
		df = filtered
	}
	if hasAgg || len(q.groupBy) > 0 {
		return executeAggregateSQL(df, items, q)
	}
	return executeProjectionSQL(df, items, q)
}

func executeAggregateSQL(df *dataframe.DataFrame, items []selectItem, q *sqlQuery) (*dataframe.DataFrame, error) {
	groupSet := make(map[string]struct{}, len(q.groupBy))
	for _, k := range q.groupBy {
		groupSet[k] = struct{}{}
	}
	aggs := make([]agg.Agg, 0, len(items))
	for i, it := range items {
		if it.isAgg {
			aggs = append(aggs, it.agg)
			continue
		}
		if _, isKey := groupSet[it.column]; isKey {
			continue
		}
		alias := it.alias
		if alias == "" {
			alias = it.column
		}
		a := agg.First(it.column).As(alias)
		aggs = append(aggs, a)
		items[i].aggName = alias
		items[i].isAgg = true
		items[i].agg = a
	}
	var grouped *dataframe.GroupedDF
	if len(q.groupBy) > 0 {
		grouped = df.GroupBy(q.groupBy...)
	} else {
		grouped = df.GroupBy()
	}
	if len(aggs) == 0 {
		if len(q.groupBy) == 0 {
			return dataframe.New()
		}
		aggs = append(aggs, agg.Count("").As("count"))
	}
	aggDF, err := grouped.Aggregate(aggs...)
	if err != nil {
		return nil, fmt.Errorf("godas sql: aggregate: %w", err)
	}
	outCols := make([]*series.Series, 0, len(items))
	for _, it := range items {
		outName := it.display
		if outName == "" {
			outName = it.alias
		}
		var srcName string
		if it.isAgg {
			srcName = it.aggName
			if srcName == "" {
				srcName = it.agg.Alias()
			}
			if !aggDF.HasCol(srcName) {
				srcName = it.agg.Alias()
			}
		} else {
			srcName = it.column
		}
		if !aggDF.HasCol(srcName) {
			return nil, fmt.Errorf("godas sql: result column %q missing", srcName)
		}
		if outName == "" {
			outName = srcName
		}
		col := aggDF.MustCol(srcName).Clone()
		col.SetName(outName)
		outCols = append(outCols, col)
	}
	out, err := dataframe.New(outCols...)
	if err != nil {
		return nil, err
	}
	return applySQLOrderLimit(out, q, nil)
}

func executeProjectionSQL(df *dataframe.DataFrame, items []selectItem, q *sqlQuery) (*dataframe.DataFrame, error) {
	outCols := make([]*series.Series, 0, len(items))
	for _, it := range items {
		if !df.HasCol(it.column) {
			return nil, fmt.Errorf("godas sql: column %q not found", it.column)
		}
		name := it.display
		if name == "" {
			name = it.alias
		}
		if name == "" {
			name = it.column
		}
		col := df.MustCol(it.column).Clone()
		col.SetName(name)
		outCols = append(outCols, col)
	}
	out, err := dataframe.New(outCols...)
	if err != nil {
		return nil, err
	}
	return applySQLOrderLimit(out, q, df)
}

func applySQLOrderLimit(df *dataframe.DataFrame, q *sqlQuery, source *dataframe.DataFrame) (*dataframe.DataFrame, error) {
	cur := df
	if len(q.orderBy) > 0 {
		outNames := cur.ColumnNames()
		pairs := make([]string, 0, len(q.orderBy)*2)
		hiddenCols := make([]*series.Series, 0)
		for i, spec := range q.orderBy {
			fields := strings.Fields(strings.TrimSpace(spec))
			if len(fields) == 0 {
				continue
			}
			col := cleanIdent(fields[0])
			dir := "asc"
			if len(fields) > 1 {
				dir = strings.ToLower(fields[1])
			}
			if dir != "asc" && dir != "desc" {
				return nil, fmt.Errorf("godas sql: invalid order direction %q", dir)
			}
			if cur.HasCol(col) {
				pairs = append(pairs, col, dir)
				continue
			}
			if source != nil && source.HasCol(col) {
				hidden := fmt.Sprintf("\x00godas_order_%d", i)
				copyCol := source.MustCol(col).Clone()
				copyCol.SetName(hidden)
				hiddenCols = append(hiddenCols, copyCol)
				pairs = append(pairs, hidden, dir)
				continue
			}
			return nil, fmt.Errorf("godas sql: order column %q not in result", col)
		}
		if len(pairs) > 0 {
			if len(hiddenCols) > 0 {
				cols := make([]*series.Series, 0, len(outNames)+len(hiddenCols))
				for _, name := range outNames {
					cols = append(cols, cur.MustCol(name).Clone())
				}
				cols = append(cols, hiddenCols...)
				work, err := dataframe.New(cols...)
				if err != nil {
					return nil, err
				}
				cur = work
			}
			sorted, err := cur.SortBy(pairs...)
			if err != nil {
				return nil, err
			}
			cur = sorted
			if len(hiddenCols) > 0 {
				projected, err := cur.Select(outNames...)
				if err != nil {
					return nil, err
				}
				cur = projected
			}
		}
	}
	if q.limit >= 0 {
		cur = cur.Head(q.limit)
	}
	return cur, nil
}
