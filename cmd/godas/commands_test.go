package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/series"
)

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	done := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(r)
		done <- string(b)
	}()
	runErr := fn()
	w.Close()
	os.Stdout = old
	out := <-done
	r.Close()
	return out, runErr
}

func runCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	dir := t.TempDir()
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	t.Setenv("HOME", dir)
	return captureStdout(t, func() error {
		root := NewRootCmd()
		root.SilenceUsage = true
		root.SilenceErrors = true
		root.SetArgs(args)
		return root.Execute()
	})
}

func runCLIIn(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	t.Setenv("HOME", dir)
	return captureStdout(t, func() error {
		root := NewRootCmd()
		root.SilenceUsage = true
		root.SilenceErrors = true
		root.SetArgs(args)
		return root.Execute()
	})
}

func testCSV(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "people.csv")
	content := "id,name,dept,salary\n1,alice,eng,100\n2,bob,eng,80\n3,carol,sales,70\n4,dave,sales,120\n5,erin,eng,90\n"
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

func parseJSONRows(t *testing.T, out string) []map[string]any {
	t.Helper()
	var rows []map[string]any
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		t.Fatalf("invalid json output %q: %v", out, err)
	}
	return rows
}

func TestParseExprConditions(t *testing.T) {
	df, _ := dataframe.New(
		series.NewInt64("age", []int64{17, 18, 30, 40}),
		series.NewString("name", []string{"Alice", "Bob", "Carol", "Dave"}),
		series.NewFloat64("score", []float64{1.5, 2.5, 3.5, 4.5}),
	)
	df.MustCol("age").Nulls()[3] = true
	cases := []struct {
		cond string
		want int
	}{
		{"age >= 18", 2},
		{"age >= 18 AND name CONTAINS 'ar'", 1},
		{"age < 18 OR age >= 30", 2},
		{"(age < 18 OR age >= 30) AND name LIKE 'C'", 1},
		{"NOT name = 'Alice'", 3},
		{"! (name = 'Alice')", 3},
		{"name != 'Alice' && score >= 3.5", 2},
		{"name == 'Bob'", 1},
		{"name <> 'Bob'", 3},
		{"age IS NOT NULL", 3},
		{"age IS NULL", 1},
		{"name = 'Alice' || name = 'Dave'", 2},
	}
	for _, tc := range cases {
		e := parseExpr(tc.cond)
		if e == nil {
			t.Fatalf("expected valid expr for %q", tc.cond)
		}
		out, err := df.Filter(e)
		if err != nil {
			t.Fatalf("filter %q failed: %v", tc.cond, err)
		}
		if out.NRows() != tc.want {
			t.Fatalf("condition %q expected %d rows got %d", tc.cond, tc.want, out.NRows())
		}
	}
	for _, bad := range []string{"", "age >=", ">= 10", "NOT", "age > 1 AND"} {
		if parseExpr(bad) != nil {
			t.Fatalf("expected invalid expression for %q", bad)
		}
	}
	nums := series.NewInt64("ids", []int64{1, 2, 3, 4})
	ndf, _ := dataframe.New(nums)
	out, err := ndf.Filter(parseExpr("ids = 2"))
	if err != nil || out.NRows() != 1 {
		t.Fatalf("numeric equality failed: %v", err)
	}
}

func TestParseAggs(t *testing.T) {
	baseSpecs := []string{
		"sum:salary", "mean:salary", "count:*", "count_distinct:dept", "std:salary",
		"var:salary", "median:salary", "product:salary", "first:name", "last:name",
		"mode:dept", "argmin:salary", "argmax:salary", "quantile:salary:0.25",
		"percentile:salary:90", "bogus:salary", "sumif:salary",
	}
	ifSpecs := []string{
		"sumif:salary:id > 2", "meanif:salary:id > 2", "countif:*:id > 2",
		"minif:salary:id > 2", "maxif:salary:id > 2", "stdif:salary:id > 2", "varif:salary:id > 2",
	}
	aggs := parseAggs(baseSpecs)
	if len(aggs) != 15 {
		t.Fatalf("expected 15 valid aggs, got %d", len(aggs))
	}
	if len(parseAggs(ifSpecs)) != 7 {
		t.Fatal("expected 7 conditional aggs")
	}
	df, _ := dataframe.New(
		series.NewInt64("id", []int64{1, 2, 3, 3}),
		series.NewString("name", []string{"a", "b", "c", "d"}),
		series.NewString("dept", []string{"x", "x", "y", "y"}),
		series.NewFloat64("salary", []float64{10, 20, 30, 40}),
	)
	out, err := df.GroupBy("dept").Aggregate(aggs...)
	if err != nil {
		t.Fatal(err)
	}
	if out.NRows() != 2 || !out.HasCol("sum_salary") || !out.HasCol("count_") {
		t.Fatalf("unexpected agg result columns %v", out.ColumnNames())
	}
	if out.MustCol("sum_salary").RawFloats()[0] != 30 {
		t.Fatalf("unexpected sum_salary %v", out.MustCol("sum_salary").RawFloats())
	}
	one := parseAggs([]string{"sumif:salary:id > 2", "countif:*:id > 2"})
	if len(one) != 2 {
		t.Fatal("expected 2 conditional aggs")
	}
	condOut, err := df.GroupBy().Aggregate(one[1])
	if err != nil || condOut.MustCol("count_if").RawInts()[0] != 2 {
		t.Fatalf("countif failed: %v %v", condOut, err)
	}
	if len(parseAggs([]string{"quantile:salary:abc"})) != 1 {
		t.Fatal("unexpected quantile parse result")
	}
}

func TestSQLParserAndExecutor(t *testing.T) {
	df, _ := dataframe.New(
		series.NewString("dept", []string{"eng", "eng", "sales", "sales"}),
		series.NewString("name", []string{"alice", "bob", "carol", "dave"}),
		series.NewFloat64("salary", []float64{100, 80, 70, 120}),
	)
	q, err := parseSQL("SELECT name, salary AS pay FROM data.csv WHERE dept = 'eng' ORDER BY salary DESC LIMIT 1")
	if err != nil {
		t.Fatal(err)
	}
	if q.table != "data.csv" || q.limit != 1 || len(q.items) != 2 {
		t.Fatalf("unexpected parsed query %+v", q)
	}
	out, err := executeSQL(df, q)
	if err != nil {
		t.Fatal(err)
	}
	if out.NRows() != 1 || out.MustCol("name").StringAt(0) != "alice" || out.MustCol("pay").RawFloats()[0] != 100 {
		t.Fatalf("unexpected projection result %v", out.ColumnNames())
	}

	grouped, err := parseSQL("SELECT dept, SUM(salary) AS total, COUNT(*) AS n FROM data.csv GROUP BY dept ORDER BY total DESC")
	if err != nil {
		t.Fatal(err)
	}
	gout, err := executeSQL(df, grouped)
	if err != nil {
		t.Fatal(err)
	}
	if gout.NRows() != 2 || gout.MustCol("dept").StringAt(0) != "sales" || gout.MustCol("total").RawFloats()[0] != 190 || gout.MustCol("n").RawInts()[0] != 2 {
		t.Fatalf("unexpected grouped sql result %v", gout.MustCol("dept").RawStrings())
	}

	global, err := parseSQL("SELECT COUNT(*) AS n, AVG(salary) AS avg_sal, MAX(salary) AS top FROM data.csv")
	if err != nil {
		t.Fatal(err)
	}
	allOut, err := executeSQL(df, global)
	if err != nil {
		t.Fatal(err)
	}
	if allOut.NRows() != 1 || allOut.MustCol("n").RawInts()[0] != 4 || allOut.MustCol("avg_sal").RawFloats()[0] != 92.5 {
		t.Fatalf("unexpected global sql result %v", allOut.ColumnNames())
	}

	star, err := parseSQL("SELECT * FROM data.csv WHERE salary > 90")
	if err != nil {
		t.Fatal(err)
	}
	sout, err := executeSQL(df, star)
	if err != nil || sout.NCols() != 3 || sout.NRows() != 2 {
		t.Fatalf("star select failed: %v", err)
	}
	uniq, err := parseSQL("SELECT dept, count_distinct(name) AS u, quantile(salary, 0.5) AS med FROM data.csv GROUP BY dept")
	if err != nil || len(uniq.items) != 3 {
		t.Fatalf("agg sql parse failed: %v", err)
	}
	if _, err := executeSQL(df, uniq); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		"DELETE FROM t", "SELECT a", "SELECT FROM t", "SELECT a FROM t LIMIT x",
		"SELECT a FROM t LIMIT -1", "SELECT badfn(a) FROM t", "SELECT sum() FROM t",
		"SELECT quantile(a, x) FROM t", "SELECT a FROM t WHERE nope = 1",
		"SELECT missing FROM t", "SELECT name FROM t ORDER BY name DESCENDING",
		"SELECT a FROM t ORDER BY missing",
	} {
		parsed, perr := parseSQL(bad)
		if perr == nil {
			_, perr = executeSQL(df, parsed)
		}
		if perr == nil {
			t.Fatalf("expected error for query %q", bad)
		}
	}
	if _, err := executeSQL(nil, q); err == nil {
		t.Fatal("expected nil dataframe sql error")
	}
	q2, _ := parseSQL("SELECT dept FROM data.csv GROUP BY nope")
	if _, err := executeSQL(df, q2); err == nil {
		t.Fatal("expected missing group column error")
	}
}

func TestCLIWhereGroupJoinMergeDiff(t *testing.T) {
	path := testCSV(t)
	out, err := runCLI(t, "filter", "--file", path, "-c", "salary > 80 AND dept = 'eng'", "--output", "csv")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "alice") || !strings.Contains(out, "erin") || strings.Contains(out, "bob,eng,80") {
		t.Fatalf("unexpected filter output %q", out)
	}
	out, err = runCLI(t, "group", "--file", path, "-b", "dept", "-a", "sum:salary", "-a", "mean:salary", "-a", "count:*", "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	rows := parseJSONRows(t, out)
	if len(rows) != 2 || rows[0]["dept"] != "eng" || rows[0]["sum_salary"].(float64) != 270 {
		t.Fatalf("unexpected group output %v", rows)
	}
	out, err = runCLI(t, "stats", "salary", "--file", path, "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	srows := parseJSONRows(t, out)
	if len(srows) != 1 || srows[0]["mean"].(float64) != 92 {
		t.Fatalf("unexpected stats output %v", srows)
	}
	out, err = runCLI(t, "stats", "name", "--file", path, "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	catRows := parseJSONRows(t, out)
	if len(catRows) != 1 || catRows[0]["column"] != "name" || catRows[0]["unique"].(float64) != 5 {
		t.Fatalf("expected categorical stats, got %v", catRows)
	}

	dir := t.TempDir()
	right := filepath.Join(dir, "jobs.csv")
	os.WriteFile(right, []byte("id,title\n1,dev\n2,dev\n4,ops\n6,qa\n"), 0644)
	out, err = runCLI(t, "join", "-l", path, "-r", right, "-o", "id", "-y", "full", "--suffix", "_job", "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	jrows := parseJSONRows(t, out)
	if len(jrows) != 6 {
		t.Fatalf("expected 6 full join rows, got %d", len(jrows))
	}
	out, err = runCLI(t, "join", "-l", path, "-r", right, "-o", "id", "-y", "semi", "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	if len(parseJSONRows(t, out)) != 3 {
		t.Fatal("unexpected semi join rows")
	}
	if _, err := runCLI(t, "join", "-l", path, "-r", right, "-o", "id", "-y", "bogus"); err == nil {
		t.Fatal("expected unsupported join type error")
	}

	out, err = runCLI(t, "merge", path, right, "--on", "id", "--how", "inner", "--suffix", "_j", "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	if len(parseJSONRows(t, out)) != 3 {
		t.Fatalf("unexpected merge output %q", out)
	}
	out, err = runCLI(t, "merge", path, path, "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	if len(parseJSONRows(t, out)) != 10 {
		t.Fatalf("unexpected concat merge rows %q", out)
	}
	if _, err := runCLI(t, "merge", path, right, "--on", "id", "--how", "bogus"); err == nil {
		t.Fatal("expected merge join type error")
	}

	changed := filepath.Join(dir, "changed.csv")
	os.WriteFile(changed, []byte("id,name,dept,salary\n1,alice,eng,100\n2,bob,eng,85\n6,frank,eng,90\n"), 0644)
	out, err = runCLI(t, "diff", path, changed, "--key", "id", "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	drows := parseJSONRows(t, out)
	if len(drows) != 5 {
		t.Fatalf("expected 5 diff rows, got %d: %v", len(drows), drows)
	}
	ops := map[string]int{}
	for _, row := range drows {
		ops[row["op"].(string)]++
	}
	if ops["changed"] != 1 || ops["removed"] != 3 || ops["added"] != 1 {
		t.Fatalf("unexpected diff ops %v", ops)
	}
	out, err = runCLI(t, "diff", path, path, "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(out) != "[]" {
		t.Fatalf("expected empty diff json, got %q", out)
	}
	if _, err := runCLI(t, "diff", path, changed, "--key", "missing"); err == nil {
		t.Fatal("expected diff missing key error")
	}
	if _, err := runCLI(t, "merge", path, "--on", "id", "--how", "inner"); err == nil {
		t.Fatal("expected merge minimum args error")
	}
}

func TestCLIHeadTailDescribeSampleSortPlotExport(t *testing.T) {
	path := testCSV(t)
	out, err := runCLI(t, "head", path, "-n", "2", "--output", "csv")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 || lines[0] != "id,name,dept,salary" {
		t.Fatalf("unexpected head csv %q", out)
	}
	out, err = runCLI(t, "tail", "--file", path, "-n", "1", "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	trows := parseJSONRows(t, out)
	if len(trows) != 1 || trows[0]["name"] != "erin" {
		t.Fatalf("unexpected tail %v", trows)
	}
	out, err = runCLI(t, "describe", path, "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	drows := parseJSONRows(t, out)
	if len(drows) != 4 {
		t.Fatalf("expected 4 describe rows, got %d", len(drows))
	}
	out, err = runCLI(t, "sample", path, "-n", "3", "--seed", "42", "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	if len(parseJSONRows(t, out)) != 3 {
		t.Fatalf("unexpected sample json %q", out)
	}
	out, err = runCLI(t, "sort", path, "--by", "dept:asc,salary:desc", "--output", "csv")
	if err != nil {
		t.Fatal(err)
	}
	sortedLines := strings.Split(strings.TrimSpace(out), "\n")
	if len(sortedLines) != 6 || !strings.HasPrefix(sortedLines[1], "1,alice") || !strings.HasPrefix(sortedLines[2], "5,erin") {
		t.Fatalf("unexpected sort output %q", out)
	}
	if _, err := runCLI(t, "sort", path, "--by", "dept:sideways"); err == nil {
		t.Fatal("expected sort direction error")
	}
	out, err = runCLI(t, "plot", path, "salary", "-b", "4", "-w", "10")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "Histogram of salary") || !strings.Contains(out, "|") {
		t.Fatalf("unexpected plot output %q", out)
	}
	if _, err := runCLI(t, "plot", path, "name"); err == nil {
		t.Fatal("expected plot non-numeric error")
	}

	dir := t.TempDir()
	parquetOut := filepath.Join(dir, "out.parquet")
	if _, err := runCLI(t, "export", "-f", path, "-o", parquetOut, "-t", "parquet"); err != nil {
		t.Fatal(err)
	}
	out, err = runCLI(t, "load", parquetOut, "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	if len(parseJSONRows(t, out)) != 5 {
		t.Fatal("parquet export/load mismatch")
	}
	tsvOut := filepath.Join(dir, "out.tsv")
	if _, err := runCLI(t, "export", "-f", path, "-o", tsvOut, "-t", "tsv"); err != nil {
		t.Fatal(err)
	}
	out, err = runCLI(t, "load", tsvOut, "--output", "csv")
	if err != nil || !strings.Contains(out, "alice") {
		t.Fatalf("tsv export/load failed: %v", err)
	}
	if _, err := runCLI(t, "export", "-f", path, "-o", filepath.Join(dir, "x.bad"), "-t", "bogus"); err == nil {
		t.Fatal("expected export format error")
	}
	out, err = runCLI(t, "load", path, "--output", "ndjson")
	if err != nil || strings.Count(strings.TrimSpace(out), "\n") != 4 {
		t.Fatalf("unexpected ndjson load: %v %q", err, out)
	}
	if _, err := runCLI(t, "load", path, "--output", "yaml"); err == nil {
		t.Fatal("expected unsupported output error")
	}
}

func TestCLISQLCommandAndConfig(t *testing.T) {
	path := testCSV(t)
	out, err := runCLI(t, "sql", "SELECT dept, SUM(salary) AS total FROM "+path+" GROUP BY dept ORDER BY total DESC", "--output", "json")
	if err != nil {
		t.Fatal(err)
	}
	rows := parseJSONRows(t, out)
	if len(rows) != 2 || rows[0]["dept"] != "eng" || rows[0]["total"].(float64) != 270 {
		t.Fatalf("unexpected sql cli output %v", rows)
	}
	if _, err := runCLI(t, "sql"); err == nil {
		t.Fatal("expected sql query required error")
	}

	dir := t.TempDir()
	data := filepath.Join(dir, "data.csv")
	os.WriteFile(data, []byte("id,val\n1,10\n2,20\n"), 0644)
	os.WriteFile(filepath.Join(dir, ".godasrc"), []byte("# config\noutput=json\n"), 0644)
	out, err = runCLIIn(t, dir, "load", data)
	if err != nil {
		t.Fatal(err)
	}
	if len(parseJSONRows(t, out)) != 2 {
		t.Fatalf("expected config output json, got %q", out)
	}
	out, err = runCLIIn(t, dir, "load", data, "--output", "csv")
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasPrefix(strings.TrimSpace(out), "[") {
		t.Fatalf("explicit output flag should override config, got %q", out)
	}
	os.WriteFile(filepath.Join(dir, ".godasrc"), []byte("--output csv\n"), 0644)
	out, err = runCLIIn(t, dir, "load", data)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(strings.TrimSpace(out), "id,val") {
		t.Fatalf("expected dashed config output csv, got %q", out)
	}
}

func TestCLIDetectsAndREPL(t *testing.T) {
	path := testCSV(t)
	if got := detectFormat("x.CSV.GZ", "auto"); got != "csv" {
		t.Fatalf("unexpected gzip format %s", got)
	}
	if got := detectFormat("x.feather", ""); got != "ipc" {
		t.Fatalf("unexpected feather format %s", got)
	}
	if got := detectFormat("x.unknown", "auto"); got != "csv" {
		t.Fatalf("unexpected fallback format %s", got)
	}
	if got := detectFormat("x.unknown", "json"); got != "json" {
		t.Fatalf("unexpected explicit format %s", got)
	}
	if _, err := loadData(path, "bogus"); err == nil {
		t.Fatal("expected unsupported load format")
	}
	if _, err := resolveFileArg(nil, ""); err == nil {
		t.Fatal("expected missing file arg error")
	}
	if _, err := resolveFileArg([]string{"a.csv"}, "b.csv"); err == nil {
		t.Fatal("expected conflicting file args error")
	}
	if p, err := resolveFileArg([]string{"a.csv"}, ""); err != nil || p != "a.csv" {
		t.Fatal("resolve file arg failed")
	}

	oldStdin := os.Stdin
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdin = r
	dir := t.TempDir()
	script := "count\ncolumns\nhead 2\nsort salary desc\nfilter salary > 90\nplot salary 3\nbadcmd\n:load " + path + "\nexit\n"
	w.WriteString(script)
	w.Close()
	out, runErr := runCLIIn(t, dir, "repl", path)
	os.Stdin = oldStdin
	r.Close()
	if runErr != nil {
		t.Fatal(runErr)
	}
	if !strings.Contains(out, "5 rows x 4 columns") || !strings.Contains(out, "id, name, dept, salary") || !strings.Contains(out, "unknown command") || !strings.Contains(out, "loaded 5 rows") {
		t.Fatalf("unexpected repl output %q", out)
	}
}
