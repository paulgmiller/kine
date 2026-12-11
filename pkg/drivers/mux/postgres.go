package mux

import (
	"context"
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

var dbName = regexp.MustCompile("^[a-z0-9_]+$")

func postgresNameLimit(template string) (int, error) {
	u, err := url.Parse(template)
	if err != nil {
		return 0, errors.New("invalid mux PostgreSQL endpoint")
	}
	// MySQL and Vitess could be added once there is a use case for their provisioning model.
	if !strings.HasPrefix(template, "postgres://") && !strings.HasPrefix(template, "postgresql://") {
		return 0, errors.New("mux requires a postgres:// or postgresql:// database template")
	}
	if u.Query().Has("database") || u.Query().Has("dbname") {
		return 0, errors.New("mux database must be selected in the URL path")
	}
	if strings.Count(template, token) != 1 || !strings.Contains(u.RawPath, token) {
		return 0, errors.New("mux requires one literal {database} placeholder in the database name")
	}
	path := strings.TrimPrefix(u.Path, "/")
	if !dbName.MatchString(strings.Replace(path, token, "x", 1)) {
		return 0, errors.New("invalid mux database name template")
	}
	limit := 63 - (len(path) - len(token))
	if limit < 18 {
		return 0, errors.New("mux database template must leave 18 characters for the resource name")
	}
	return limit, nil
}

func openPostgres(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config) (server.Backend, error) {
	config, err := pgsql.ParseConfig(cfg.DataSourceName, cfg.BackendTLSConfig)
	if err != nil {
		return nil, errors.New("invalid child PostgreSQL connection configuration")
	}
	if err := ensurePostgres(ctx, config); err != nil {
		return nil, err
	}
	_, db, err := pgsql.New(ctx, wg, cfg)
	return db, err
}

func ensurePostgres(ctx context.Context, config *pgx.ConnConfig) error {
	target := config.Database
	conn, err := pgx.ConnectConfig(ctx, config)
	if err == nil {
		// CockroachDB can accept a connection before resolving its database.
		_, err = conn.Exec(ctx, "SELECT count(*) FROM information_schema.tables WHERE false")
		conn.Close(ctx)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "3D000" {
		return err
	}
	for _, maintenance := range []string{"defaultdb", "postgres"} {
		config.Database = maintenance
		conn, err = pgx.ConnectConfig(ctx, config)
		if err != nil {
			continue
		}
		_, err = conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{target}.Sanitize())
		conn.Close(ctx)
		if err == nil || (errors.As(err, &pgErr) && pgErr.Code == "42P04") {
			return nil
		}
		if !errors.As(err, &pgErr) || pgErr.Code != "3D000" {
			return err
		}
	}
	return fmt.Errorf("database creation via maintenance connection: %w", err)
}
