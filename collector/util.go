package collector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
)

var logger = slog.Default()

// SetLogger replaces the package logger.
func SetLogger(l *slog.Logger) {
	if l != nil {
		logger = l
	}
}

// combineErr joins the non-nil errors (nil if there are none).
func combineErr(errs ...error) error {
	return errors.Join(errs...)
}

// queryEach runs query and calls fn for every row. Errors returned by fn are
// collected and do not stop the iteration.
func queryEach(ctx context.Context, db *sql.DB, query string, fn func(rows *sql.Rows) error, args ...any) error {
	logger.Debug("query database", "sql", query)

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	errs := make([]error, 0)
	for rows.Next() {
		if err := fn(rows); err != nil {
			errs = append(errs, err)
		}
	}
	if err := rows.Err(); err != nil {
		errs = append(errs, err)
	}

	return combineErr(errs...)
}

// queryOne runs a query that returns exactly one row and scans it into dest.
func queryOne(ctx context.Context, db *sql.DB, query string, dest ...any) error {
	logger.Debug("query database", "sql", query)
	return db.QueryRowContext(ctx, query).Scan(dest...)
}

var dbnameRe = regexp.MustCompile(`(^|\s)dbname\s*=\s*('(?:[^'\\]|\\.)*'|\S+)`)

// dsnForDatabase returns a copy of dsn that connects to database dbname.
// Both URL (postgres://...) and key/value (host=... dbname=...) forms are
// supported.
func dsnForDatabase(dsn, dbname string) (string, error) {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return "", fmt.Errorf("invalid data source url: %w", err)
		}
		u.Path = "/" + dbname
		u.RawPath = ""
		return u.String(), nil
	}

	quoted := "dbname='" + strings.ReplaceAll(strings.ReplaceAll(dbname, `\`, `\\`), `'`, `\'`) + "'"
	if dbnameRe.MatchString(dsn) {
		return dbnameRe.ReplaceAllStringFunc(dsn, func(m string) string {
			if strings.HasPrefix(m, " ") || strings.HasPrefix(m, "\t") {
				return m[:1] + quoted
			}
			return quoted
		}), nil
	}
	return strings.TrimSpace(dsn + " " + quoted), nil
}

// withDatabase opens a short lived connection to dbname, runs fn and closes
// the connection.
func withDatabase(ctx context.Context, dbname string, fn func(conn *sql.DB) error) error {
	dsn, err := dsnForDatabase(dataSourceName, dbname)
	if err != nil {
		return err
	}

	conn, err := sql.Open("postgres", dsn)
	if err != nil {
		return err
	}
	defer conn.Close()

	conn.SetMaxOpenConns(1)
	conn.SetMaxIdleConns(1)

	if err := conn.PingContext(ctx); err != nil {
		return fmt.Errorf("connect to database %q: %w", dbname, err)
	}

	return fn(conn)
}

// listDatabases returns the user databases that accept connections.
func listDatabases(ctx context.Context, db *sql.DB) ([]string, error) {
	const q = `SELECT datname FROM pg_catalog.pg_database
	           WHERE datallowconn AND NOT datistemplate AND datname NOT IN ('gpperfmon')
	           ORDER BY datname`
	names := make([]string, 0)
	err := queryEach(ctx, db, q, func(rows *sql.Rows) error {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		if !databaseExcluded(name) {
			names = append(names, name)
		}
		return nil
	})
	return names, err
}

func databaseExcluded(name string) bool {
	for _, ex := range options.ExcludeDatabases {
		if ex == name {
			return true
		}
	}
	return false
}

func boolToFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
