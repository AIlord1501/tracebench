package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"
)

// RunMigrations applies all unapplied top-level *.sql files in dir in
// lexicographical order (ignoring subdirectories and non-SQL files).
//
// Applied filenames are tracked in schema_migrations, making repeated calls
// idempotent. Each migration runs inside its own transaction alongside its
// schema_migrations insert so partial failures roll back cleanly. On success,
// it returns the filenames applied during this invocation in execution order
// (nil when the database is already up to date).
func RunMigrations(ctx context.Context, pool *pgxpool.Pool, dir string) ([]string, error) {
	const createMigrationsTable = `
CREATE TABLE IF NOT EXISTS schema_migrations (
    filename TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);`

	if _, err := pool.Exec(ctx, createMigrationsTable); err != nil {
		return nil, fmt.Errorf("ensure schema_migrations table: %w", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read migrations dir %q: %w", dir, err)
	}

	var files []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if filepath.Ext(entry.Name()) == ".sql" {
			files = append(files, entry.Name())
		}
	}
	// Rely on zero-padded numeric filename prefixes (e.g. 001_init.sql) for deterministic order.
	sort.Strings(files)

	rows, err := pool.Query(ctx, `SELECT filename FROM schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("query applied migrations: %w", err)
	}
	appliedSet := make(map[string]struct{})
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan applied migration: %w", err)
		}
		appliedSet[name] = struct{}{}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate applied migrations: %w", err)
	}

	var applied []string
	for _, filename := range files {
		if _, done := appliedSet[filename]; done {
			continue
		}

		sqlBytes, err := os.ReadFile(filepath.Join(dir, filename))
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", filename, err)
		}

		// Execute the DDL and record its filename in one transaction so tracking never drifts from schema state.
		tx, err := pool.Begin(ctx)
		if err != nil {
			return nil, fmt.Errorf("begin migration %s: %w", filename, err)
		}

		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("exec migration %s: %w", filename, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (filename) VALUES ($1)`, filename); err != nil {
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("record migration %s: %w", filename, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit migration %s: %w", filename, err)
		}

		applied = append(applied, filename)
	}

	return applied, nil
}
