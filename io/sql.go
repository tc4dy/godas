package io

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/tc4dy/godas/dataframe"
	"github.com/tc4dy/godas/series"
)

type Queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func ReadSQLContext(ctx context.Context, db *sql.DB, query string, args ...any) (*dataframe.DataFrame, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if db == nil {
		return nil, fmt.Errorf("godas: nil sql database")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("godas: sql query: %w", err)
	}
	defer rows.Close()
	return scanSQLRows(rows)
}

func ReadSQL(db *sql.DB, query string, args ...any) (*dataframe.DataFrame, error) {
	return ReadSQLContext(context.Background(), db, query, args...)
}

func ReadSQLQueryContext(ctx context.Context, q Queryer, query string, args ...any) (*dataframe.DataFrame, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if q == nil {
		return nil, fmt.Errorf("godas: nil sql queryer")
	}
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("godas: sql query: %w", err)
	}
	defer rows.Close()
	return scanSQLRows(rows)
}

func scanSQLRows(rows *sql.Rows) (*dataframe.DataFrame, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("godas: sql columns: %w", err)
	}
	if len(cols) == 0 {
		return dataframe.New()
	}
	records := make([]map[string]any, 0)
	values := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range values {
		ptrs[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("godas: sql scan: %w", err)
		}
		rec := make(map[string]any, len(cols))
		for i, name := range cols {
			switch v := values[i].(type) {
			case []byte:
				rec[name] = string(v)
			case time.Time:
				rec[name] = v
			default:
				rec[name] = v
			}
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("godas: sql rows: %w", err)
	}
	if len(records) == 0 {
		seriesList := make([]*series.Series, len(cols))
		for i, c := range cols {
			seriesList[i] = series.NewString(c, []string{})
		}
		return dataframe.New(seriesList...)
	}
	df, err := DataFrameFromRecords(records)
	if err != nil {
		return nil, err
	}
	ordered := make([]string, 0, len(cols))
	for _, c := range cols {
		if df.HasCol(c) {
			ordered = append(ordered, c)
		}
	}
	if len(ordered) == len(df.ColumnNames()) {
		return df.Select(ordered...)
	}
	return df, nil
}

func WriteSQLContext(ctx context.Context, db *sql.DB, table string, df *dataframe.DataFrame) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if db == nil {
		return fmt.Errorf("godas: nil sql database")
	}
	if df == nil {
		return fmt.Errorf("godas: nil dataframe")
	}
	if table == "" {
		return fmt.Errorf("godas: sql table name cannot be empty")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	names := df.ColumnNames()
	if len(names) == 0 {
		return fmt.Errorf("godas: cannot write dataframe with no columns to sql")
	}
	quotedTable := quoteIdent(table)
	defs := make([]string, len(names))
	for i, name := range names {
		defs[i] = quoteIdent(name) + " " + sqlTypeFor(df.MustCol(name).DType())
	}
	create := "CREATE TABLE IF NOT EXISTS " + quotedTable + " (" + strings.Join(defs, ", ") + ")"
	if _, err := db.ExecContext(ctx, create); err != nil {
		return fmt.Errorf("godas: sql create table: %w", err)
	}
	if df.NRows() == 0 {
		return nil
	}
	placeholders := make([]string, len(names))
	for i := range names {
		placeholders[i] = "?"
	}
	quotedCols := make([]string, len(names))
	for i, name := range names {
		quotedCols[i] = quoteIdent(name)
	}
	insert := "INSERT INTO " + quotedTable + " (" + strings.Join(quotedCols, ", ") + ") VALUES (" + strings.Join(placeholders, ", ") + ")"
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("godas: sql begin: %w", err)
	}
	stmt, err := tx.PrepareContext(ctx, insert)
	if err != nil {
		tx.Rollback()
		return fmt.Errorf("godas: sql prepare: %w", err)
	}
	defer stmt.Close()
	row := make([]any, len(names))
	for i := 0; i < df.NRows(); i++ {
		if err := ctx.Err(); err != nil {
			tx.Rollback()
			return err
		}
		for j, name := range names {
			s := df.MustCol(name)
			if s.IsNull(i) {
				row[j] = nil
				continue
			}
			switch s.DType() {
			case series.Float64:
				v, _ := s.GetFloat64(i)
				row[j] = v
			case series.Int64:
				v, _ := s.GetInt64(i)
				row[j] = v
			case series.String:
				v, _ := s.GetString(i)
				row[j] = v
			case series.Bool:
				v, _ := s.GetBool(i)
				row[j] = v
			case series.Time:
				v, _ := s.GetTime(i)
				row[j] = v
			}
		}
		if _, err := stmt.ExecContext(ctx, row...); err != nil {
			tx.Rollback()
			return fmt.Errorf("godas: sql insert row %d: %w", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("godas: sql commit: %w", err)
	}
	return nil
}

func WriteSQL(db *sql.DB, table string, df *dataframe.DataFrame) error {
	return WriteSQLContext(context.Background(), db, table, df)
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func sqlTypeFor(dt series.DType) string {
	switch dt {
	case series.Float64:
		return "DOUBLE PRECISION"
	case series.Int64:
		return "BIGINT"
	case series.Bool:
		return "BOOLEAN"
	case series.Time:
		return "TIMESTAMP"
	default:
		return "TEXT"
	}
}
