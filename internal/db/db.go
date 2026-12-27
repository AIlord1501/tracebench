// Package db manages PostgreSQL connectivity, schema migrations, and raw SQL
// persistence for TraceBench via pgx/v5/pgxpool without an ORM.
package db

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Store wraps a pgx connection pool for TraceBench SQL operations.
// It is safe for concurrent use by multiple HTTP handler goroutines.
type Store struct {
	pool *pgxpool.Pool
}

// NewPool parses databaseURL, opens a PostgreSQL connection pool, and eagerly
// verifies connectivity with Ping. If Ping fails, the pool is closed before
// returning the error so no background connections leak.
func NewPool(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return pool, nil
}

// NewStore creates a Store backed by the given connection pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Pool returns the underlying pgx connection pool for direct access in callers
// such as health checks, migrations, or integration tests.
func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

// Ping verifies PostgreSQL connectivity using the underlying pool.
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}
