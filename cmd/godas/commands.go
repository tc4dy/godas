package main

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
	"github.com/tc4dy/godas/agg"
	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/expr"
	"github.com/tc4dy/godas/io"
	"github.com/tc4dy/godas/join"
	"github.com/tc4dy/godas/stats"
)

const version = "1.1.5"

type rcConfig map[string]string

func loadRC() rcConfig {
	cfg := rcConfig{}
	candidates := []string{".godasrc"}
	if home, err := os.UserHomeDir(); err == nil {
		candidates = append(candidates, filepath.Join(home, ".godasrc"))
	}
	for _, path := range candidates {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		lines := strings.Split(string(data), "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			if strings.HasPrefix(line, "--") {
				line = strings.TrimSpace(strings.TrimPrefix(line, "--"))
				if k, v, ok := strings.Cut(line, "="); ok {
					cfg[strings.TrimSpace(k)] = strings.Trim(strings.TrimSpace(v), `"'`)
					continue
				}
				if k, v, ok := strings.Cut(line, " "); ok {
					cfg[strings.TrimSpace(k)] = strings.Trim(strings.TrimSpace(v), `"'`)
					continue
				}
				cfg[line] = "true"
				continue
			}
			if k, v, ok := strings.Cut(line, "="); ok {
				cfg[strings.TrimSpace(k)] = strings.Trim(strings.TrimSpace(v), `"'`)
			}
		}
	}
	return cfg
}

func NewRootCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "godas",
		Short:   "Go Data Analysis Suite",
		Long:    "GODAS - High-performance data analysis for Go",
		Version: version,
		PersistentPreRunE: func(c *cobra.Command, args []string) error {
			cfg := loadRC()
			if out, ok := cfg["output"]; ok && out != "" && c.Flags().Lookup("output") != nil && !c.Flags().Changed("output") {
				if err := c.Flags().Set("output", out); err != nil {
					return err
				}
			}
			return nil
		},
	}
	cmd.PersistentFlags().String("output", "table", "Output format (table, json, csv, ndjson)")
	cmd.AddCommand(
		NewLoadCmd(),
		NewFilterCmd(),
		NewGroupCmd(),
		NewStatsCmd(),
		NewJoinCmd(),
		NewExportCmd(),
		NewSQLCmd(),
		NewHeadCmd(),
		NewTailCmd(),
		NewDescribeCmd(),
		NewSampleCmd(),
		NewSortCmd(),
		NewMergeCmd(),
		NewDiffCmd(),
		NewPlotCmd(),
		NewREPLCmd(),
	)
	return cmd
}

func outputFormat(cmd *cobra.Command) string {
	if cmd == nil {
		return "table"
	}
	v, err := cmd.Flags().GetString("output")
	if err != nil || v == "" {
		return "table"
	}
	return strings.ToLower(strings.TrimSpace(v))
}

func emit(cmd *cobra.Command, df *dataframe.DataFrame) error {
	if df == nil {
		return fmt.Errorf("godas: nil dataframe")
	}
	switch outputFormat(cmd) {
	case "table", "":
		return printDataFrame(df, Table)
	case "json":
		return printDataFrame(df, JSON)
	case "csv":
		return printDataFrame(df, CSV)
	case "ndjson", "jsonl":
		return printNDJSON(df)
	default:
		return fmt.Errorf("godas: unsupported output format %q", outputFormat(cmd))
	}
}

func printNDJSON(df *dataframe.DataFrame) error {
	return io.WriteNDJSONTo(df, os.Stdout)
}

func NewLoadCmd() *cobra.Command {
	var format string
	cmd := &cobra.Command{
		Use:   "load [file]",
		Short: "Load data from file",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			df, err := loadData(args[0], format)
			if err != nil {
				return err
			}
			return emit(cmd, df)
		},
	}
	cmd.Flags().StringVarP(&format, "format", "f", "auto", "Input format (auto, csv, tsv, psv, json, ndjson, parquet, ipc)")
	return cmd
}

func NewFilterCmd() *cobra.Command {
	var file, condition, format string
	cmd := &cobra.Command{
		Use:   "filter",
		Short: "Filter rows by condition",
		RunE: func(cmd *cobra.Command, args []string) error {
			df, err := loadData(file, format)
			if err != nil {
				return err
			}
			e := parseExpr(condition)
			if e == nil {
				return fmt.Errorf("godas: invalid condition: %s", condition)
			}
			filtered, err := df.Filter(e)
			if err != nil {
				return err
			}
			return emit(cmd, filtered)
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&condition, "condition", "c", "", "Filter condition")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.MarkFlagRequired("file")
	cmd.MarkFlagRequired("condition")
	return cmd
}

func NewGroupCmd() *cobra.Command {
	var file, by, format string
	var aggs []string
	cmd := &cobra.Command{
		Use:   "group",
		Short: "Group by columns and aggregate",
		RunE: func(cmd *cobra.Command, args []string) error {
			df, err := loadData(file, format)
			if err != nil {
				return err
			}
			keys := splitCSVFlag(by)
			if len(keys) == 0 {
				return fmt.Errorf("godas: group requires at least one column")
			}
			grouped := df.GroupBy(keys...)
			aggList := parseAggs(aggs)
			if len(aggList) == 0 {
				return fmt.Errorf("godas: no valid aggregations provided")
			}
			result, err := grouped.Aggregate(aggList...)
			if err != nil {
				return err
			}
			return emit(cmd, result)
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&by, "by", "b", "", "Group by columns (comma-separated)")
	cmd.Flags().StringSliceVarP(&aggs, "agg", "a", []string{}, "Aggregations (e.g., sum:col, mean:col)")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.MarkFlagRequired("file")
	cmd.MarkFlagRequired("by")
	return cmd
}

func NewStatsCmd() *cobra.Command {
	var file, format string
	cmd := &cobra.Command{
		Use:   "stats [column]",
		Short: "Show statistics for a column",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			col := args[0]
			df, err := loadData(file, format)
			if err != nil {
				return err
			}
			s, err := df.Col(col)
			if err != nil {
				return err
			}
			sum := stats.Describe(s)
			if sum == nil {
				return fmt.Errorf("godas: column %q is not numeric", col)
			}
			if outputFormat(cmd) != "table" {
				row := map[string]any{
					"column": col,
					"count":  int64(sum.Count),
					"nulls":  int64(sum.NNull),
				}
				if sum.Numeric {
					row["mean"] = sum.Mean
					row["std"] = sum.Std
					row["min"] = sum.Min
					row["q25"] = sum.Q25
					row["median"] = sum.Median
					row["q75"] = sum.Q75
					row["max"] = sum.Max
				} else {
					row["unique"] = int64(sum.Unique)
					if sum.Top != nil {
						row["top"] = fmt.Sprint(sum.Top)
					}
					row["freq"] = int64(sum.Freq)
				}
				out, err := io.DataFrameFromRecords([]map[string]any{row})
				if err != nil {
					return err
				}
				return emit(cmd, out)
			}
			if sum.Numeric {
				fmt.Printf("Count: %d\n", sum.Count)
				fmt.Printf("Mean: %f\n", sum.Mean)
				fmt.Printf("Std: %f\n", sum.Std)
				fmt.Printf("Min: %f\n", sum.Min)
				fmt.Printf("25%%: %f\n", sum.Q25)
				fmt.Printf("Median: %f\n", sum.Median)
				fmt.Printf("75%%: %f\n", sum.Q75)
				fmt.Printf("Max: %f\n", sum.Max)
				fmt.Printf("Nulls: %d\n", sum.NNull)
				return nil
			}
			fmt.Printf("Count: %d\n", sum.Count)
			fmt.Printf("Unique: %d\n", sum.Unique)
			if sum.Top != nil {
				fmt.Printf("Top: %v\n", sum.Top)
			}
			fmt.Printf("Freq: %d\n", sum.Freq)
			fmt.Printf("Nulls: %d\n", sum.NNull)
			return nil
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.MarkFlagRequired("file")
	return cmd
}

func NewJoinCmd() *cobra.Command {
	var file1, file2, on, format, joinType, suffix string
	cmd := &cobra.Command{
		Use:   "join",
		Short: "Join two datasets",
		RunE: func(cmd *cobra.Command, args []string) error {
			left, err := loadData(file1, format)
			if err != nil {
				return err
			}
			right, err := loadData(file2, format)
			if err != nil {
				return err
			}
			keys := splitCSVFlag(on)
			var result *dataframe.DataFrame
			switch strings.ToLower(joinType) {
			case "inner":
				result, err = join.Run(left, right, join.Options{How: join.InnerJoin, On: keys, Suffix: suffix})
			case "left":
				result, err = join.Run(left, right, join.Options{How: join.LeftJoin, On: keys, Suffix: suffix})
			case "right":
				result, err = join.Run(left, right, join.Options{How: join.RightJoin, On: keys, Suffix: suffix})
			case "full", "outer", "full_outer":
				result, err = join.Run(left, right, join.Options{How: join.FullJoin, On: keys, Suffix: suffix})
			case "cross":
				result, err = join.Run(left, right, join.Options{How: join.CrossJoin, On: keys, Suffix: suffix})
			case "semi":
				result, err = join.Run(left, right, join.Options{How: join.LeftSemiJoin, On: keys, Suffix: suffix})
			case "anti":
				result, err = join.Run(left, right, join.Options{How: join.LeftAntiJoin, On: keys, Suffix: suffix})
			default:
				return fmt.Errorf("unsupported join type: %s", joinType)
			}
			if err != nil {
				return err
			}
			return emit(cmd, result)
		},
	}
	cmd.Flags().StringVarP(&file1, "left", "l", "", "Left file")
	cmd.Flags().StringVarP(&file2, "right", "r", "", "Right file")
	cmd.Flags().StringVarP(&on, "on", "o", "", "Join columns (comma-separated)")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.Flags().StringVarP(&joinType, "type", "y", "inner", "Join type (inner, left, right, full, cross, semi, anti)")
	cmd.Flags().StringVar(&suffix, "suffix", "_right", "Suffix for overlapping right columns")
	cmd.MarkFlagRequired("left")
	cmd.MarkFlagRequired("right")
	return cmd
}

func NewExportCmd() *cobra.Command {
	var file, output, format string
	cmd := &cobra.Command{
		Use:   "export",
		Short: "Export data to file",
		RunE: func(cmd *cobra.Command, args []string) error {
			df, err := loadData(file, "auto")
			if err != nil {
				return err
			}
			if err := writeData(df, output, format); err != nil {
				return err
			}
			fmt.Printf("Exported to %s\n", output)
			return nil
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&output, "output", "o", "output.csv", "Output file")
	cmd.Flags().StringVarP(&format, "format", "t", "csv", "Output format (csv, tsv, psv, json, ndjson, parquet, ipc)")
	cmd.MarkFlagRequired("file")
	return cmd
}

func writeData(df *dataframe.DataFrame, output, format string) error {
	switch strings.ToLower(format) {
	case "csv":
		return io.WriteCSV(df, output)
	case "tsv":
		return io.WriteTSV(df, output)
	case "psv":
		return io.WritePSV(df, output)
	case "json":
		return io.WriteJSON(df, output)
	case "ndjson", "jsonl":
		return io.WriteNDJSON(df, output)
	case "parquet":
		return io.WriteParquet(df, output)
	case "ipc", "arrow", "feather":
		return io.WriteIPC(df, output)
	default:
		return fmt.Errorf("unsupported export format: %s", format)
	}
}

func detectFormat(file, format string) string {
	f := strings.ToLower(strings.TrimSpace(format))
	if f != "" && f != "auto" {
		return f
	}
	name := strings.ToLower(file)
	name = strings.TrimSuffix(name, ".gz")
	ext := strings.TrimPrefix(filepath.Ext(name), ".")
	switch ext {
	case "csv":
		return "csv"
	case "tsv":
		return "tsv"
	case "psv":
		return "psv"
	case "json":
		return "json"
	case "ndjson", "jsonl":
		return "ndjson"
	case "parquet":
		return "parquet"
	case "ipc", "arrow", "feather":
		return "ipc"
	default:
		return "csv"
	}
}

func loadData(file, format string) (*dataframe.DataFrame, error) {
	kind := detectFormat(file, format)
	switch kind {
	case "csv":
		return io.ReadCSV(file)
	case "tsv":
		return io.ReadTSV(file)
	case "psv":
		return io.ReadPSV(file)
	case "json":
		return io.ReadJSON(file)
	case "ndjson", "jsonl":
		return io.ReadNDJSON(file)
	case "parquet":
		return io.ReadParquet(file)
	case "ipc", "arrow", "feather":
		return io.ReadIPC(file)
	default:
		return nil, fmt.Errorf("unsupported format: %s", format)
	}
}

func splitCSVFlag(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func splitLogical(s string, wordA, symA, wordB, symB string) (string, string, int, int) {
	upper := strings.ToUpper(s)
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
		case '\'', '"':
			quote = c
			continue
		case '(':
			depth++
			continue
		case ')':
			if depth > 0 {
				depth--
			}
			continue
		}
		if depth != 0 {
			continue
		}
		if strings.HasPrefix(upper[i:], symA) {
			return s[:i], s[i+len(symA):], i, len(symA)
		}
		if strings.HasPrefix(upper[i:], symB) {
			return s[:i], s[i+len(symB):], i, len(symB)
		}
		for _, w := range []string{wordA, wordB} {
			if len(w) > 0 && strings.HasPrefix(upper[i:], w) {
				beforeOK := i == 0 || !isWordByte(upper[i-1])
				after := i + len(w)
				afterOK := after >= len(s) || !isWordByte(upper[after])
				if beforeOK && afterOK {
					return s[:i], s[after:], i, len(w)
				}
			}
		}
	}
	return "", "", -1, 0
}

func isWordByte(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'
}

func stripOuterParens(s string) string {
	for len(s) >= 2 && s[0] == '(' && s[len(s)-1] == ')' {
		depth := 0
		balanced := true
		for i := 0; i < len(s)-1; i++ {
			if s[i] == '(' {
				depth++
			} else if s[i] == ')' {
				depth--
				if depth == 0 {
					balanced = false
					break
				}
			}
		}
		if !balanced {
			break
		}
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	return s
}

func parseExpr(cond string) expr.Expr {
	s := strings.TrimSpace(cond)
	if s == "" {
		return nil
	}
	s = stripOuterParens(s)
	upper := strings.ToUpper(s)
	if strings.HasPrefix(upper, "NOT ") {
		inner := parseExpr(strings.TrimSpace(s[4:]))
		if inner == nil {
			return nil
		}
		return expr.Not(inner)
	}
	if strings.HasPrefix(s, "!") && !strings.HasPrefix(s, "!=") {
		inner := parseExpr(strings.TrimSpace(s[1:]))
		if inner == nil {
			return nil
		}
		return expr.Not(inner)
	}
	if l, r, _, _ := splitLogical(s, "OR", "||", "OR", "||"); l != "" || r != "" {
		le := parseExpr(l)
		re := parseExpr(r)
		if le == nil || re == nil {
			return nil
		}
		return expr.Or(le, re)
	}
	if l, r, _, _ := splitLogical(s, "AND", "&&", "AND", "&&"); l != "" || r != "" {
		if strings.TrimSpace(l) == "" || strings.TrimSpace(r) == "" {
			return nil
		}
		le := parseExpr(l)
		re := parseExpr(r)
		if le == nil || re == nil {
			return nil
		}
		return expr.And(le, re)
	}
	if len(s) >= 8 && strings.EqualFold(s[len(s)-8:], " IS NULL") {
		return expr.Col(strings.TrimSpace(s[:len(s)-8])).IsNull()
	}
	if len(s) >= 12 && strings.EqualFold(s[len(s)-12:], " IS NOT NULL") {
		return expr.Col(strings.TrimSpace(s[:len(s)-12])).IsNotNull()
	}
	if l, r, _, _ := splitLogical(s, "CONTAINS", "CONTAINS", "LIKE", "LIKE"); l != "" && r != "" {
		return expr.Col(strings.TrimSpace(l)).Contains(unquoteValue(strings.TrimSpace(r)))
	}
	ops := []struct {
		sym string
		op  string
	}{
		{">=", "ge"}, {"<=", "le"}, {"!=", "ne"}, {"==", "eq"}, {"<>", "ne"}, {"=", "eq"}, {">", "gt"}, {"<", "lt"},
	}
	for _, cand := range ops {
		idx := indexOutsideQuotes(s, cand.sym)
		if idx < 0 {
			continue
		}
		col := strings.TrimSpace(s[:idx])
		raw := strings.TrimSpace(s[idx+len(cand.sym):])
		if col == "" || raw == "" {
			return nil
		}
		val := literalValue(raw)
		c := expr.Col(col)
		switch cand.op {
		case "gt":
			return c.Gt(val)
		case "ge":
			return c.Gte(val)
		case "lt":
			return c.Lt(val)
		case "le":
			return c.Lte(val)
		case "eq":
			return c.Eq(val)
		case "ne":
			return c.Neq(val)
		}
	}
	return nil
}

func indexOutsideQuotes(s, sub string) int {
	quote := byte(0)
	depth := 0
	for i := 0; i+len(sub) <= len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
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
		if depth == 0 && s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func unquoteValue(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

func literalValue(s string) any {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		return s[1 : len(s)-1]
	}
	lower := strings.ToLower(s)
	if lower == "true" {
		return true
	}
	if lower == "false" {
		return false
	}
	if lower == "null" || lower == "nil" {
		return nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f
	}
	return s
}

func parseFloat(s string) float64 {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0
	}
	return f
}

func parseAggs(aggs []string) []agg.Agg {
	out := make([]agg.Agg, 0, len(aggs))
	for _, a := range aggs {
		parts := strings.SplitN(a, ":", 3)
		if len(parts) < 2 {
			continue
		}
		fn := strings.ToLower(strings.TrimSpace(parts[0]))
		col := strings.TrimSpace(parts[1])
		if fn == "count" && col == "*" {
			out = append(out, agg.Count(""))
			continue
		}
		switch fn {
		case "sum":
			out = append(out, agg.Sum(col))
		case "mean", "avg":
			out = append(out, agg.Mean(col))
		case "count":
			out = append(out, agg.Count(col))
		case "count_distinct", "distinct", "nunique":
			out = append(out, agg.CountDistinct(col))
		case "min":
			out = append(out, agg.Min(col))
		case "max":
			out = append(out, agg.Max(col))
		case "std":
			out = append(out, agg.Std(col))
		case "var", "variance":
			out = append(out, agg.Var(col))
		case "median":
			out = append(out, agg.Median(col))
		case "product", "prod":
			out = append(out, agg.Product(col))
		case "first":
			out = append(out, agg.First(col))
		case "last":
			out = append(out, agg.Last(col))
		case "mode":
			out = append(out, agg.Mode(col))
		case "argmin":
			out = append(out, agg.ArgMin(col))
		case "argmax":
			out = append(out, agg.ArgMax(col))
		case "quantile":
			q := 0.5
			if len(parts) == 3 {
				q = parseFloat(parts[2])
			}
			out = append(out, agg.Quantile(col, q))
		case "percentile":
			p := 50.0
			if len(parts) == 3 {
				p = parseFloat(parts[2])
			}
			out = append(out, agg.Percentile(col, p))
		case "sumif", "meanif", "countif", "minif", "maxif", "stdif", "varif":
			if len(parts) < 3 {
				continue
			}
			cond := parseExpr(parts[2])
			if cond == nil {
				continue
			}
			switch fn {
			case "sumif":
				out = append(out, agg.SumIf(col, cond))
			case "meanif":
				out = append(out, agg.MeanIf(col, cond))
			case "countif":
				out = append(out, agg.CountIf(cond))
			case "minif":
				out = append(out, agg.MinIf(col, cond))
			case "maxif":
				out = append(out, agg.MaxIf(col, cond))
			case "stdif":
				out = append(out, agg.StdIf(col, cond))
			case "varif":
				out = append(out, agg.VarIf(col, cond))
			}
		}
	}
	return out
}

func readLines(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		out = append(out, sc.Text())
	}
	return out, sc.Err()
}
