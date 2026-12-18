package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/io"
	"github.com/tc4dy/godas/join"
	"github.com/tc4dy/godas/series"
	"github.com/tc4dy/godas/stats"
)

func resolveFileArg(args []string, flagFile string) (string, error) {
	if flagFile != "" {
		if len(args) > 0 && args[0] != "" && args[0] != flagFile {
			return "", fmt.Errorf("godas: file provided both as argument and flag")
		}
		return flagFile, nil
	}
	if len(args) > 0 {
		return args[0], nil
	}
	return "", fmt.Errorf("godas: input file is required")
}

func NewHeadCmd() *cobra.Command {
	var file, format string
	var n int
	cmd := &cobra.Command{
		Use:   "head [file]",
		Short: "Show the first rows of a dataset",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path, err := resolveFileArg(args, file)
			if err != nil {
				return err
			}
			df, err := loadData(path, format)
			if err != nil {
				return err
			}
			return emit(cmd, df.Head(n))
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.Flags().IntVarP(&n, "rows", "n", 10, "Number of rows")
	return cmd
}

func NewTailCmd() *cobra.Command {
	var file, format string
	var n int
	cmd := &cobra.Command{
		Use:   "tail [file]",
		Short: "Show the last rows of a dataset",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path, err := resolveFileArg(args, file)
			if err != nil {
				return err
			}
			df, err := loadData(path, format)
			if err != nil {
				return err
			}
			return emit(cmd, df.Tail(n))
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.Flags().IntVarP(&n, "rows", "n", 10, "Number of rows")
	return cmd
}

func NewDescribeCmd() *cobra.Command {
	var file, format string
	cmd := &cobra.Command{
		Use:   "describe [file]",
		Short: "Describe all columns in a dataset",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path, err := resolveFileArg(args, file)
			if err != nil {
				return err
			}
			df, err := loadData(path, format)
			if err != nil {
				return err
			}
			summaries := df.Describe()
			records := make([]map[string]any, 0, df.NCols())
			for _, name := range df.ColumnNames() {
				sum := summaries[name]
				if sum == nil {
					continue
				}
				rec := map[string]any{
					"column":        name,
					"type":          df.MustCol(name).DType().String(),
					"count":         int64(sum.Count),
					"nulls":         int64(sum.NNull),
					"missing_ratio": float64(sum.NNull) / float64(biggerInt(1, df.NRows())),
				}
				if sum.Numeric {
					rec["mean"] = sum.Mean
					rec["std"] = sum.Std
					rec["min"] = sum.Min
					rec["q25"] = sum.Q25
					rec["median"] = sum.Median
					rec["q75"] = sum.Q75
					rec["max"] = sum.Max
				} else {
					rec["unique"] = int64(sum.Unique)
					if sum.Top != nil {
						rec["top"] = fmt.Sprint(sum.Top)
						rec["freq"] = int64(sum.Freq)
					}
				}
				records = append(records, rec)
			}
			out, err := io.DataFrameFromRecords(records)
			if err != nil {
				return err
			}
			return emit(cmd, out)
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	return cmd
}

func biggerInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func NewSampleCmd() *cobra.Command {
	var file, format string
	var n int
	var seed int64
	cmd := &cobra.Command{
		Use:   "sample [file]",
		Short: "Sample rows from a dataset",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path, err := resolveFileArg(args, file)
			if err != nil {
				return err
			}
			df, err := loadData(path, format)
			if err != nil {
				return err
			}
			var out *dataframe.DataFrame
			if cmd.Flags().Changed("seed") {
				out, err = df.SampleWithSeed(n, seed)
			} else {
				out, err = df.Sample(n)
			}
			if err != nil {
				return err
			}
			return emit(cmd, out)
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.Flags().IntVarP(&n, "rows", "n", 10, "Number of rows")
	cmd.Flags().Int64Var(&seed, "seed", 0, "Random seed")
	return cmd
}

func parseSortKeys(spec string, desc bool) ([]string, error) {
	keys := splitCSVFlag(spec)
	if len(keys) == 0 {
		return nil, fmt.Errorf("godas: at least one sort column is required")
	}
	pairs := make([]string, 0, len(keys)*2)
	for _, key := range keys {
		name := key
		dir := "asc"
		if desc {
			dir = "desc"
		}
		if i := strings.LastIndex(key, ":"); i > 0 {
			name = strings.TrimSpace(key[:i])
			d := strings.ToLower(strings.TrimSpace(key[i+1:]))
			switch d {
			case "asc", "ascending", "a":
				dir = "asc"
			case "desc", "descending", "d":
				dir = "desc"
			default:
				return nil, fmt.Errorf("godas: invalid sort direction %q for column %q", d, name)
			}
		}
		if name == "" {
			return nil, fmt.Errorf("godas: empty sort column")
		}
		pairs = append(pairs, name, dir)
	}
	return pairs, nil
}

func NewSortCmd() *cobra.Command {
	var file, format, by string
	var desc bool
	cmd := &cobra.Command{
		Use:   "sort [file]",
		Short: "Sort a dataset by one or more columns",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path, err := resolveFileArg(args, file)
			if err != nil {
				return err
			}
			df, err := loadData(path, format)
			if err != nil {
				return err
			}
			if by == "" && df.NCols() > 0 {
				by = df.ColumnNames()[0]
			}
			pairs, err := parseSortKeys(by, desc)
			if err != nil {
				return err
			}
			out, err := df.SortBy(pairs...)
			if err != nil {
				return err
			}
			return emit(cmd, out)
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.Flags().StringVarP(&by, "by", "b", "", "Sort columns, optionally with :asc or :desc")
	cmd.Flags().BoolVarP(&desc, "desc", "d", false, "Sort descending by default")
	return cmd
}

func NewMergeCmd() *cobra.Command {
	var format, on, how, suffix string
	cmd := &cobra.Command{
		Use:   "merge [files...]",
		Short: "Merge datasets by concatenating rows or joining on keys",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			frames := make([]*dataframe.DataFrame, 0, len(args))
			for _, path := range args {
				df, err := loadData(path, format)
				if err != nil {
					return err
				}
				frames = append(frames, df)
			}
			keys := splitCSVFlag(on)
			if len(keys) == 0 {
				out, err := join.UnionAll(frames...)
				if err != nil {
					return err
				}
				return emit(cmd, out)
			}
			joinType := join.InnerJoin
			switch strings.ToLower(how) {
			case "inner":
				joinType = join.InnerJoin
			case "left":
				joinType = join.LeftJoin
			case "right":
				joinType = join.RightJoin
			case "full", "outer":
				joinType = join.FullJoin
			default:
				return fmt.Errorf("godas: unsupported merge join type %q", how)
			}
			acc := frames[0]
			for _, next := range frames[1:] {
				var err error
				acc, err = join.Run(acc, next, join.Options{How: joinType, On: keys, Suffix: suffix})
				if err != nil {
					return err
				}
			}
			return emit(cmd, acc)
		},
	}
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.Flags().StringVarP(&on, "on", "o", "", "Join columns (comma-separated); omit to concatenate rows")
	cmd.Flags().StringVar(&how, "how", "inner", "Join type for keyed merge (inner, left, right, full)")
	cmd.Flags().StringVar(&suffix, "suffix", "_right", "Suffix for overlapping right columns")
	return cmd
}

func NewDiffCmd() *cobra.Command {
	var format, key string
	cmd := &cobra.Command{
		Use:   "diff [left] [right]",
		Short: "Compare two datasets",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			left, err := loadData(args[0], format)
			if err != nil {
				return err
			}
			right, err := loadData(args[1], format)
			if err != nil {
				return err
			}
			keyCols := splitCSVFlag(key)
			for _, k := range keyCols {
				if !left.HasCol(k) || !right.HasCol(k) {
					return fmt.Errorf("godas diff: key column %q missing", k)
				}
			}
			diff, err := buildDiff(left, right, keyCols)
			if err != nil {
				return err
			}
			return emit(cmd, diff)
		},
	}
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.Flags().StringVarP(&key, "key", "k", "", "Key columns (comma-separated); default compares by row index")
	return cmd
}

func rowKey(df *dataframe.DataFrame, row int, keyCols []string, seen map[string]int) string {
	var base string
	if len(keyCols) == 0 {
		base = "row:" + strconv.Itoa(row)
	} else {
		parts := make([]string, len(keyCols))
		for i, k := range keyCols {
			s := df.MustCol(k)
			if s.IsNull(row) {
				parts[i] = "<null>"
			} else {
				parts[i] = s.StringAt(row)
			}
		}
		base = strings.Join(parts, "\x1f")
	}
	seen[base]++
	if seen[base] > 1 {
		return base + "#" + strconv.Itoa(seen[base])
	}
	return base
}

func buildDiff(left, right *dataframe.DataFrame, keyCols []string) (*dataframe.DataFrame, error) {
	leftKeys := make([]string, left.NRows())
	seen := make(map[string]int)
	for i := 0; i < left.NRows(); i++ {
		leftKeys[i] = rowKey(left, i, keyCols, seen)
	}
	rightKeys := make([]string, right.NRows())
	seen = make(map[string]int)
	for i := 0; i < right.NRows(); i++ {
		rightKeys[i] = rowKey(right, i, keyCols, seen)
	}
	rightIndex := make(map[string]int, right.NRows())
	for i, k := range rightKeys {
		rightIndex[k] = i
	}
	names := left.ColumnNames()
	for _, n := range right.ColumnNames() {
		if !left.HasCol(n) {
			names = append(names, n)
		}
	}
	type diffRow struct {
		op       string
		key      string
		leftRow  int
		rightRow int
	}
	rows := make([]diffRow, 0)
	matchedRight := make([]bool, right.NRows())
	for li, k := range leftKeys {
		ri, ok := rightIndex[k]
		if !ok {
			rows = append(rows, diffRow{op: "removed", key: k, leftRow: li, rightRow: -1})
			continue
		}
		matchedRight[ri] = true
		changed := false
		for _, n := range names {
			lv := ""
			rv := ""
			if left.HasCol(n) && !left.MustCol(n).IsNull(li) {
				lv = left.MustCol(n).StringAt(li)
			}
			if right.HasCol(n) && !right.MustCol(n).IsNull(ri) {
				rv = right.MustCol(n).StringAt(ri)
			}
			if lv != rv {
				changed = true
				break
			}
		}
		if changed {
			rows = append(rows, diffRow{op: "changed", key: k, leftRow: li, rightRow: ri})
		}
	}
	for ri, k := range rightKeys {
		if !matchedRight[ri] {
			rows = append(rows, diffRow{op: "added", key: k, leftRow: -1, rightRow: ri})
		}
	}
	records := make([]map[string]any, len(rows))
	for i, row := range rows {
		rec := map[string]any{"op": row.op, "key": row.key}
		for _, n := range names {
			rec[n+"_left"] = ""
			rec[n+"_right"] = ""
			if row.leftRow >= 0 && left.HasCol(n) {
				s := left.MustCol(n)
				if !s.IsNull(row.leftRow) {
					rec[n+"_left"] = s.StringAt(row.leftRow)
				}
			}
			if row.rightRow >= 0 && right.HasCol(n) {
				s := right.MustCol(n)
				if !s.IsNull(row.rightRow) {
					rec[n+"_right"] = s.StringAt(row.rightRow)
				}
			}
		}
		records[i] = rec
	}
	if len(records) == 0 {
		cols := make([]*series.Series, 0, len(names)*2+2)
		cols = append(cols, series.NewString("op", []string{}), series.NewString("key", []string{}))
		for _, n := range names {
			cols = append(cols, series.NewString(n+"_left", []string{}), series.NewString(n+"_right", []string{}))
		}
		return dataframe.New(cols...)
	}
	df, err := io.DataFrameFromRecords(records)
	if err != nil {
		return nil, err
	}
	order := []string{"op", "key"}
	for _, n := range names {
		order = append(order, n+"_left", n+"_right")
	}
	return df.Select(order...)
}

func NewPlotCmd() *cobra.Command {
	var file, format, column string
	var bins, width int
	cmd := &cobra.Command{
		Use:   "plot [file] [column]",
		Short: "Render an ASCII histogram of a numeric column",
		Args:  cobra.MaximumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			path := file
			if len(args) >= 1 {
				path = args[0]
			}
			if len(args) == 2 {
				column = args[1]
			}
			if path == "" {
				return fmt.Errorf("godas: input file is required")
			}
			if column == "" {
				return fmt.Errorf("godas: column is required")
			}
			df, err := loadData(path, format)
			if err != nil {
				return err
			}
			s, err := df.Col(column)
			if err != nil {
				return err
			}
			if bins < 1 {
				return fmt.Errorf("godas: bins must be at least 1")
			}
			if width < 1 {
				return fmt.Errorf("godas: width must be at least 1")
			}
			hist, err := stats.Histogram(s, bins)
			if err != nil {
				return err
			}
			if len(hist) == 0 {
				fmt.Println("no numeric values to plot")
				return nil
			}
			peakCount := 0
			for _, b := range hist {
				if b.Count > peakCount {
					peakCount = b.Count
				}
			}
			fmt.Printf("Histogram of %s (%d bins)\n", column, bins)
			for _, b := range hist {
				barLen := 0
				if peakCount > 0 {
					barLen = b.Count * width / peakCount
				}
				if b.Count > 0 && barLen == 0 {
					barLen = 1
				}
				fmt.Printf("[%10.4g, %10.4g) | %-*s %d\n", b.Lower, b.Upper, width, strings.Repeat("#", barLen), b.Count)
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "Input file")
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	cmd.Flags().StringVarP(&column, "column", "c", "", "Numeric column to plot")
	cmd.Flags().IntVarP(&bins, "bins", "b", 10, "Number of histogram bins")
	cmd.Flags().IntVarP(&width, "width", "w", 40, "Longest bar width")
	return cmd
}

func NewREPLCmd() *cobra.Command {
	var format string
	cmd := &cobra.Command{
		Use:   "repl [file]",
		Short: "Start an interactive data exploration session",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var df *dataframe.DataFrame
			if len(args) == 1 {
				loaded, err := loadData(args[0], format)
				if err != nil {
					return err
				}
				df = loaded
			}
			scanner := bufio.NewScanner(os.Stdin)
			scanner.Buffer(make([]byte, 1024*1024), 16*1024*1024)
			for {
				fmt.Print("godas> ")
				if !scanner.Scan() {
					break
				}
				line := strings.TrimSpace(scanner.Text())
				if line == "" {
					continue
				}
				if line == "quit" || line == "exit" || line == "\\q" || line == ":q" {
					break
				}
				if strings.HasPrefix(line, ":load ") || strings.HasPrefix(line, "load ") {
					path := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(line, ":load "), "load "))
					loaded, err := loadData(path, format)
					if err != nil {
						fmt.Printf("error: %v\n", err)
						continue
					}
					df = loaded
					fmt.Printf("loaded %d rows x %d columns\n", df.NRows(), df.NCols())
					continue
				}
				if df == nil {
					fmt.Println("no dataframe loaded; use :load <file>")
					continue
				}
				if err := runREPLCommand(cmd, &df, line); err != nil {
					fmt.Printf("error: %v\n", err)
				}
			}
			if err := scanner.Err(); err != nil {
				return err
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&format, "format", "t", "auto", "File format")
	return cmd
}

func runREPLCommand(cmd *cobra.Command, dfPtr **dataframe.DataFrame, line string) error {
	df := *dfPtr
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return nil
	}
	switch strings.ToLower(fields[0]) {
	case "columns", "cols":
		fmt.Println(strings.Join(df.ColumnNames(), ", "))
		return nil
	case "count", "rows":
		fmt.Printf("%d rows x %d columns\n", df.NRows(), df.NCols())
		return nil
	case "head":
		n := 10
		if len(fields) > 1 {
			if v, err := strconv.Atoi(fields[1]); err == nil {
				n = v
			}
		}
		return emit(cmd, df.Head(n))
	case "tail":
		n := 10
		if len(fields) > 1 {
			if v, err := strconv.Atoi(fields[1]); err == nil {
				n = v
			}
		}
		return emit(cmd, df.Tail(n))
	case "describe":
		return emit(cmd, describeFrame(df))
	case "filter":
		cond := strings.TrimSpace(strings.TrimPrefix(line, fields[0]))
		e := parseExpr(cond)
		if e == nil {
			return fmt.Errorf("invalid condition: %s", cond)
		}
		out, err := df.Filter(e)
		if err != nil {
			return err
		}
		return emit(cmd, out)
	case "sort":
		if len(fields) < 2 {
			return fmt.Errorf("usage: sort <column> [asc|desc]")
		}
		dir := "asc"
		if len(fields) > 2 {
			dir = strings.ToLower(fields[2])
		}
		pairs, err := parseSortKeys(fields[1], dir == "desc")
		if err != nil {
			return err
		}
		out, err := df.SortBy(pairs...)
		if err != nil {
			return err
		}
		*dfPtr = out
		return emit(cmd, out)
	case "plot":
		if len(fields) < 2 {
			return fmt.Errorf("usage: plot <column> [bins]")
		}
		s, err := df.Col(fields[1])
		if err != nil {
			return err
		}
		bins := 10
		if len(fields) > 2 {
			if v, err := strconv.Atoi(fields[2]); err == nil {
				bins = v
			}
		}
		hist, err := stats.Histogram(s, bins)
		if err != nil {
			return err
		}
		peakCount := 0
		for _, b := range hist {
			if b.Count > peakCount {
				peakCount = b.Count
			}
		}
		for _, b := range hist {
			barLen := 0
			if peakCount > 0 {
				barLen = b.Count * 40 / peakCount
			}
			fmt.Printf("[%10.4g, %10.4g) | %-40s %d\n", b.Lower, b.Upper, strings.Repeat("#", barLen), b.Count)
		}
		return nil
	default:
		return fmt.Errorf("unknown command %q", fields[0])
	}
}

func describeFrame(df *dataframe.DataFrame) *dataframe.DataFrame {
	summaries := df.Describe()
	records := make([]map[string]any, 0, df.NCols())
	for _, name := range df.ColumnNames() {
		sum := summaries[name]
		if sum == nil {
			continue
		}
		rec := map[string]any{
			"column": name,
			"type":   df.MustCol(name).DType().String(),
			"count":  int64(sum.Count),
			"nulls":  int64(sum.NNull),
		}
		if sum.Numeric {
			rec["mean"] = sum.Mean
			rec["std"] = sum.Std
			rec["min"] = sum.Min
			rec["median"] = sum.Median
			rec["max"] = sum.Max
		} else {
			rec["unique"] = int64(sum.Unique)
			if sum.Top != nil {
				rec["top"] = fmt.Sprint(sum.Top)
			}
		}
		records = append(records, rec)
	}
	out, err := io.DataFrameFromRecords(records)
	if err != nil {
		return df.Clone()
	}
	return out
}
