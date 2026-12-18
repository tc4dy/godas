package io_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	stdio "io"
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/io"
	"github.com/tc4dy/godas/series"
)

type fakeSQLState struct {
	mu    sync.Mutex
	execs []string
	args  [][]driver.Value
	cols  []string
	data  [][]driver.Value
}

var fakeStates sync.Map

func init() {
	sql.Register("godasfake", &fakeSQLDriver{})
}

func fakeState(t *testing.T, dsn string) *fakeSQLState {
	t.Helper()
	state := &fakeSQLState{
		cols: []string{"id", "name", "score", "active"},
		data: [][]driver.Value{
			{int64(1), []byte("alice"), 1.5, true},
			{int64(2), nil, nil, false},
		},
	}
	fakeStates.Store(dsn, state)
	return state
}

func openFakeSQL(t *testing.T, dsn string) (*sql.DB, *fakeSQLState) {
	t.Helper()
	state := fakeState(t, dsn)
	db, err := sql.Open("godasfake", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db, state
}

type fakeSQLDriver struct{}

func (d *fakeSQLDriver) Open(dsn string) (driver.Conn, error) {
	v, ok := fakeStates.Load(dsn)
	if !ok {
		return nil, errors.New("unknown fake dsn")
	}
	return &fakeConn{st: v.(*fakeSQLState)}, nil
}

type fakeConn struct {
	st *fakeSQLState
}

func (c *fakeConn) Prepare(query string) (driver.Stmt, error) {
	return &fakeStmt{st: c.st, query: query}, nil
}

func (c *fakeConn) Close() error { return nil }

func (c *fakeConn) Begin() (driver.Tx, error) { return &fakeTx{}, nil }

type fakeTx struct{}

func (t *fakeTx) Commit() error   { return nil }
func (t *fakeTx) Rollback() error { return nil }

type fakeStmt struct {
	st    *fakeSQLState
	query string
}

func (s *fakeStmt) Close() error  { return nil }
func (s *fakeStmt) NumInput() int { return -1 }

func (s *fakeStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	if strings.Contains(strings.ToUpper(s.query), "FAIL") {
		return nil, errors.New("forced exec failure")
	}
	s.st.execs = append(s.st.execs, s.query)
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(s.query)), "INSERT") {
		copied := make([]driver.Value, len(args))
		copy(copied, args)
		s.st.args = append(s.st.args, copied)
	}
	return driver.RowsAffected(1), nil
}

func (s *fakeStmt) Query(args []driver.Value) (driver.Rows, error) {
	if strings.Contains(strings.ToUpper(s.query), "FAIL") {
		return nil, errors.New("forced query failure")
	}
	return &fakeRows{cols: s.st.cols, data: s.st.data}, nil
}

type fakeRows struct {
	cols []string
	data [][]driver.Value
	pos  int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }

func (r *fakeRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.data) {
		return stdio.EOF
	}
	copy(dest, r.data[r.pos])
	r.pos++
	return nil
}

func TestReadSQL(t *testing.T) {
	db, _ := openFakeSQL(t, "read")
	df, err := io.ReadSQL(db, "SELECT * FROM users")
	if err != nil {
		t.Fatal(err)
	}
	if df.NRows() != 2 || df.NCols() != 4 {
		t.Fatalf("unexpected shape %dx%d", df.NRows(), df.NCols())
	}
	names := df.ColumnNames()
	want := []string{"id", "name", "score", "active"}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("unexpected column order %v", names)
		}
	}
	if df.MustCol("id").DType() != series.Int64 || df.MustCol("id").RawInts()[1] != 2 {
		t.Fatal("int sql column failed")
	}
	if df.MustCol("name").StringAt(0) != "alice" || !df.MustCol("name").IsNull(1) {
		t.Fatal("string sql column failed")
	}
	if df.MustCol("score").RawFloats()[0] != 1.5 || !df.MustCol("score").IsNull(1) {
		t.Fatal("float sql column failed")
	}
	if df.MustCol("active").DType() != series.Bool || df.MustCol("active").RawBools()[1] {
		t.Fatal("bool sql column failed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := io.ReadSQLContext(ctx, db, "SELECT 1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled context error, got %v", err)
	}
	if _, err := io.ReadSQLContext(nil, db, "SELECT 1"); err != nil {
		t.Fatal("nil context should fall back to background")
	}
	if _, err := io.ReadSQL(nil, "SELECT 1"); err == nil {
		t.Fatal("expected nil db error")
	}
	if _, err := io.ReadSQLQueryContext(context.Background(), nil, "SELECT 1"); err == nil {
		t.Fatal("expected nil queryer error")
	}
	if _, err := io.ReadSQLContext(context.Background(), db, "SELECT FAIL"); err == nil {
		t.Fatal("expected forced query error")
	}
}

func TestWriteSQL(t *testing.T) {
	db, state := openFakeSQL(t, "write")
	id := series.NewInt64("id", []int64{1, 2})
	name := series.NewString("name", []string{"alice", "bob"})
	score := series.NewFloat64("score", []float64{1.5, math.NaN()})
	note := series.NewString("note", []string{"a", ""})
	note.Nulls()[1] = true
	df, err := dataframe.New(id, name, score, note)
	if err != nil {
		t.Fatal(err)
	}
	if err := io.WriteSQLContext(context.Background(), db, "users", df); err != nil {
		t.Fatal(err)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if len(state.execs) != 3 {
		t.Fatalf("expected create plus two inserts, got %v", state.execs)
	}
	if !strings.HasPrefix(state.execs[0], "CREATE TABLE IF NOT EXISTS \"users\"") {
		t.Fatalf("unexpected create statement %q", state.execs[0])
	}
	if !strings.Contains(state.execs[0], "\"id\" BIGINT") || !strings.Contains(state.execs[0], "\"score\" DOUBLE PRECISION") {
		t.Fatalf("unexpected ddl types %q", state.execs[0])
	}
	if !strings.Contains(state.execs[1], "INSERT INTO \"users\" (\"id\", \"name\", \"score\", \"note\") VALUES (?, ?, ?, ?)") {
		t.Fatalf("unexpected insert %q", state.execs[1])
	}
	if len(state.args) != 2 || len(state.args[0]) != 4 {
		t.Fatalf("unexpected stored args %v", state.args)
	}
	if state.args[0][0] != int64(1) || state.args[0][1] != "alice" || state.args[0][2] != 1.5 || state.args[0][3] != "a" {
		t.Fatalf("unexpected first row args %v", state.args[0])
	}
	if state.args[1][2] != nil || state.args[1][3] != nil {
		t.Fatalf("expected null args, got %v", state.args[1])
	}

	if err := io.WriteSQL(nil, "users", df); err == nil {
		t.Fatal("expected nil db write error")
	}
	if err := io.WriteSQLContext(context.Background(), db, "", df); err == nil {
		t.Fatal("expected empty table error")
	}
	if err := io.WriteSQLContext(context.Background(), db, "users", nil); err == nil {
		t.Fatal("expected nil dataframe error")
	}
	empty, _ := dataframe.New()
	if err := io.WriteSQLContext(context.Background(), db, "empty", empty); err == nil {
		t.Fatal("expected no-column write error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := io.WriteSQLContext(ctx, db, "users", df); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled write error, got %v", err)
	}
	failDB, _ := openFakeSQL(t, "fail")
	if err := io.WriteSQLContext(context.Background(), failDB, "users FAIL", df); err == nil {
		t.Fatal("expected forced create failure")
	}
}
