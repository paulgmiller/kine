package mux

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/pgsql"
	"github.com/k3s-io/kine/pkg/util"
)

var dbName = regexp.MustCompile("^[a-z0-9_]+$")

func postgresNameLimit(template string) (int, error) {
	u, err := url.Parse(template)
	if err != nil {
		return 0, errors.New("invalid mux PostgreSQL endpoint")
	}
	if u.Query().Has("database") || u.Query().Has("dbname") {
		return 0, errors.New("mux database must be selected in the URL path")
	}
	path := strings.TrimPrefix(u.Path, "/")
	if !strings.Contains(path, token) || !dbName.MatchString(strings.Replace(path, token, "x", 1)) {
		return 0, errors.New("invalid mux database name template")
	}
	return 63 - len(strings.Replace(path, token, "", 1)), nil
}

func ensurePostgres(ctx context.Context, cfg drivers.Config) error {
	_, dsn := util.SchemeAndAddress(cfg.Endpoint)
	config, err := pgsql.ParseConfig(dsn, cfg.BackendTLSConfig)
	if err != nil {
		return errors.New("invalid child PostgreSQL connection configuration")
	}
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
