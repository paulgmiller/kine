package mux

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/pgsql"
	"github.com/k3s-io/kine/pkg/server"
)

var dbPath = regexp.MustCompile("^/[a-z0-9_-]{1,63}$")

func validatePostgres(dsn string) error {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || !strings.HasPrefix(dsn, u.Scheme+"://") || !dbPath.MatchString(u.Path) || u.Fragment != "" {
		return errors.New("mux requires a PostgreSQL URL with one lowercase database name, e.g. postgres://user@host/cluster1")
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return errors.New("invalid mux PostgreSQL query parameters")
	}
	for key := range q {
		switch strings.ToLower(key) {
		case "database", "dbname", "search_path", "options":
			return errors.New("mux selects the database from the URL path and sets search_path for each resource")
		}
	}
	return nil
}

// The double underscore cannot occur in a name derived from valid DNS labels.
func schemaName(resource string) string {
	const limit = 63
	name := "kine_" + resource
	if len(name) <= limit {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	return name[:limit-18] + "__" + hex.EncodeToString(sum[:8])
}

func openPostgres(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config, name string) (server.Backend, error) {
	schema := schemaName(name)
	config, err := pgsql.ParseConfig(cfg.DataSourceName, cfg.BackendTLSConfig)
	if err != nil {
		return nil, errors.New("invalid child PostgreSQL connection configuration")
	}
	// Configure the provisioning connection the same way as the eventual pool.
	config.RuntimeParams["search_path"] = schema
	conn, err := connectParent(ctx, config)
	if err != nil {
		return nil, err
	}
	defer conn.Close(ctx)

	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		return nil, err
	}
	cockroach := strings.Contains(strings.ToLower(version), "cockroachdb")
	if err := configurePool(cfg, schema, cockroach); err != nil {
		return nil, err
	}
	if !cockroach {
		// PostgreSQL's concurrent CREATE ... IF NOT EXISTS can race in the catalogs.
		// Keep the session lock until pgsql.New finishes its DDL.
		if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtext($1))", schema); err != nil {
			return nil, err
		}
	}
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name=$1)", schema).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		if _, err := conn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
			return nil, err
		}
	}
	var current string
	if err := conn.QueryRow(ctx, "SELECT current_schema()").Scan(&current); err != nil {
		return nil, err
	}
	if current != schema {
		return nil, fmt.Errorf("expected schema %q, got %q", schema, current)
	}
	_, db, err := pgsql.New(ctx, wg, cfg)
	return db, err
}

func configurePool(cfg *drivers.Config, schema string, cockroach bool) error {
	u, err := url.Parse(cfg.Scheme + "://" + cfg.DataSourceName)
	if err != nil {
		return errors.New("invalid PostgreSQL URL")
	}
	q := u.Query()
	// Set the path on every physical connection. Never fall back to public.kine.
	q.Set("search_path", schema)
	if cockroach {
		// Kine polls revisions in sequence. CockroachDB's default SERIAL uses unique_rowid().
		if mode := q.Get("serial_normalization"); mode != "" && mode != "sql_sequence" {
			return errors.New("mux requires serial_normalization=sql_sequence on CockroachDB")
		}
		q.Set("serial_normalization", "sql_sequence")
	}
	u.RawQuery = q.Encode()
	cfg.Endpoint = u.String()
	cfg.DataSourceName = strings.TrimPrefix(cfg.Endpoint, cfg.Scheme+"://")

	return nil
}

func connectParent(ctx context.Context, config *pgx.ConnConfig) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, config)
	if err == nil {
		// CockroachDB may defer database resolution until the first query.
		_, err = conn.Exec(ctx, "SELECT count(*) FROM information_schema.tables WHERE false")
		if err == nil {
			return conn, nil
		}
		conn.Close(ctx)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "3D000" {
		return nil, err
	}
	maintenance := config.Copy()
	delete(maintenance.RuntimeParams, "search_path")
	for _, db := range []string{"defaultdb", "postgres"} {
		maintenance.Database = db
		conn, err = pgx.ConnectConfig(ctx, maintenance)
		if err != nil {
			continue
		}
		_, err = conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{config.Database}.Sanitize())
		conn.Close(ctx)
		if err == nil || (errors.As(err, &pgErr) && pgErr.Code == "42P04") {
			return pgx.ConnectConfig(ctx, config)
		}
		if !errors.As(err, &pgErr) || pgErr.Code != "3D000" {
			return nil, err
		}
	}
	return nil, fmt.Errorf("create mux database: %w", err)
}
