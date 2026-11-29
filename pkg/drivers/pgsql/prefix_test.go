package pgsql

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

// Exercise the real schema, including global revision uniqueness across names
// and refusing to silently reuse a legacy primary key.
func TestCockroachPrefixPrimaryKey(t *testing.T) {
	dsn := os.Getenv("KINE_PREFIX_TEST_DSN")
	if dsn == "" {
		t.Skip("set KINE_PREFIX_TEST_DSN to an isolated CockroachDB server")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin := stdlib.OpenDB(*cfg)
	defer admin.Close()
	open := func(t *testing.T) *sql.DB {
		t.Helper()
		name := fmt.Sprintf("prefix_test_%d", time.Now().UnixNano())
		if _, err := admin.Exec(`CREATE DATABASE "` + name + `"`); err != nil {
			t.Fatal(err)
		}
		c := cfg.Copy()
		c.Database = name
		db := stdlib.OpenDB(*c)
		t.Cleanup(func() {
			db.Close()
			if _, err := admin.Exec(`DROP DATABASE "` + name + `" CASCADE`); err != nil {
				t.Error(err)
			}
		})
		return db
	}
	t.Run("fresh-and-reopen", func(t *testing.T) {
		t.Setenv("KINE_COCKROACH_PREFIX_PRIMARY_KEY", "true")
		db := open(t)
		if err := setup(db); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO kine (id, name) VALUES (42, '/registry/pods/default/a')`); err != nil {
			t.Fatal(err)
		}
		_, err := db.Exec(`INSERT INTO kine (id, name) VALUES (42, '/registry/secrets/other/b')`)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != pgerrcode.UniqueViolation || pgErr.ConstraintName != "kine_id_key" {
			t.Fatalf("expected global revision constraint violation, got %v", err)
		}
		if err := setup(db); err != nil {
			t.Fatalf("reopen: %v", err)
		}
	})
	t.Run("legacy-rejected", func(t *testing.T) {
		t.Setenv("KINE_COCKROACH_PREFIX_PRIMARY_KEY", "false")
		db := open(t)
		if err := setup(db); err != nil {
			t.Fatal(err)
		}
		t.Setenv("KINE_COCKROACH_PREFIX_PRIMARY_KEY", "true")
		if err := setup(db); err == nil || !strings.Contains(err.Error(), "requires a fresh database") {
			t.Fatalf("expected legacy layout rejection, got %v", err)
		}
	})
}
