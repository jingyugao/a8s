package storage

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

// startEmbeddedPG boots a disposable local PostgreSQL for v3 integration tests.
// Like the existing PG suite, it is opt-in (A8S_PI_EMBEDDED_PG=1) so the routine
// suite stays database-free. When A8S_PI_V3_DATABASE_URL is set it instead uses
// that external database (schema pre-applied by the operator), e.g. a k3s PG
// reached over port-forward.
func startEmbeddedPG(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if dsn := os.Getenv("A8S_PI_V3_DATABASE_URL"); dsn != "" {
		pool, err := pgxpool.New(context.Background(), dsn)
		if err != nil {
			t.Fatalf("connect external: %v", err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	if os.Getenv("A8S_PI_EMBEDDED_PG") != "1" {
		t.Skip("set A8S_PI_EMBEDDED_PG=1 or A8S_PI_V3_DATABASE_URL to run PostgreSQL integration tests")
	}
	port := uint32(55432)
	cfg := embeddedpostgres.DefaultConfig().
		Port(port).
		Database("a8s_pi_v3").
		Username("a8s").
		Password("a8s").
		RuntimePath(t.TempDir()).
		StartTimeout(60 * time.Second)
	pg := embeddedpostgres.NewDatabase(cfg)
	if err := pg.Start(); err != nil {
		t.Fatalf("embedded postgres start failed: %v", err)
	}
	t.Cleanup(func() { _ = pg.Stop() })
	dsn := "postgres://a8s:a8s@127.0.0.1:55432/a8s_pi_v3?sslmode=disable"
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func applyV3Schema(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if os.Getenv("A8S_PI_V3_DATABASE_URL") != "" {
		return // external database is provisioned once by the operator script
	}
	raw, err := os.ReadFile("pi_threads_v3.sql")
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	var b strings.Builder
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), `\`) {
			continue // psql meta-commands are not SQL
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	if _, err := pool.Exec(context.Background(), b.String()); err != nil {
		t.Fatalf("apply v3 schema: %v", err)
	}
}

func TestV3SchemaProvision(t *testing.T) {
	pool := startEmbeddedPG(t)
	applyV3Schema(t, pool)
	ctx := context.Background()
	var n int
	err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.tables
		WHERE table_schema='public' AND table_name LIKE 'a8s_pi_%'`).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}
	if n < 13 {
		t.Fatalf("expected >=13 a8s_pi tables, got %d", n)
	}
	t.Logf("v3 schema provisioned: %d tables", n)
}
