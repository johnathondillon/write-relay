//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type slotCleanupExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

// Closing the client connection does not wait for the PostgreSQL backend to
// release its slot. Retry only object_in_use, bounded by the cleanup context.
func dropReplicationSlot(ctx context.Context, conn slotCleanupExecutor, slot string) error {
	for {
		_, err := conn.Exec(ctx, "SELECT pg_drop_replication_slot($1)", slot)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "55006" {
			return err
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("waiting to drop replication slot %q: %w", slot, ctx.Err())
		case <-timer.C:
		}
	}
}

// Observe a real server rejection before releasing the fixture or canceling
// cleanup, so the regression does not depend on winning a scheduling race.
type slotCleanupObserver struct {
	*pgx.Conn
	onBusy func()
}

func (c *slotCleanupObserver) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	tag, err := c.Conn.Exec(ctx, query, args...)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "55006" && c.onBusy != nil {
		callback := c.onBusy
		c.onBusy = nil
		callback()
	}
	return tag, err
}

func TestReplicationSlotCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dsn := os.Getenv("WRITERELAY_INTEGRATION_DSN")
	if dsn == "" {
		dsn = "postgres://postgres:postgres-dev-password@localhost:5432/writerelay?sslmode=disable"
	}
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	slot, publication := "wr_cleanup_"+suffix, "wr_cleanup_pub_"+suffix
	if _, err := admin.Exec(ctx, "CREATE PUBLICATION "+publication); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		// These are fallbacks for an assertion failure before the slot is dropped.
		_ = dropReplicationSlot(cleanup, admin, slot)
		if _, err := admin.Exec(cleanup, "DROP PUBLICATION "+publication); err != nil {
			t.Error(err)
		}
	}()
	var lsnText string
	if err := admin.QueryRow(ctx, "SELECT lsn::text FROM pg_create_logical_replication_slot($1, 'pgoutput')", slot).Scan(&lsnText); err != nil {
		t.Fatal(err)
	}
	lsn, err := pglogrepl.ParseLSN(lsnText)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["replication"] = "database"
	replication, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer replication.Close(context.Background())
	if err := pglogrepl.StartReplication(ctx, replication, slot, lsn, pglogrepl.StartReplicationOptions{
		Mode:       pglogrepl.LogicalReplication,
		PluginArgs: []string{"proto_version '1'", "publication_names '" + publication + "'"},
	}); err != nil {
		t.Fatal(err)
	}

	// An active slot must not be ignored, nor may cleanup wait indefinitely.
	blocked, cancelBlocked := context.WithCancel(ctx)
	defer cancelBlocked()
	observer := &slotCleanupObserver{Conn: admin, onBusy: cancelBlocked}
	if err := dropReplicationSlot(blocked, observer, slot); !errors.Is(err, context.Canceled) {
		t.Fatalf("active-slot cleanup should honor cancellation, got %v", err)
	}
	// Release only after the server has rejected a drop. The same cleanup call
	// must retry and succeed once PostgreSQL processes the disconnect.
	observer.onBusy = func() {
		if err := replication.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := dropReplicationSlot(ctx, observer, slot); err != nil {
		t.Fatalf("cleanup after replication disconnect: %v", err)
	}
	var pgErr *pgconn.PgError
	if err := dropReplicationSlot(ctx, admin, slot); !errors.As(err, &pgErr) || pgErr.Code != "42704" {
		t.Fatalf("missing-slot error must remain visible, got %v", err)
	}
}
