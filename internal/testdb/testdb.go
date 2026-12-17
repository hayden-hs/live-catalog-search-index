// Package testdb provisions disposable PostgreSQL schemas for opt-in tests.
package testdb

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/hayden-hs/live-catalog-search-index/internal/lab"
	"github.com/jackc/pgx/v5/pgxpool"
)

// New never accepts a user-supplied schema name. Only the unique schema that
// this call successfully created is eligible for cleanup.
func New(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	if os.Getenv("INTEGRATION_TESTS") != "1" {
		t.Skip("set INTEGRATION_TESTS=1 with the lab PostgreSQL instance running")
	}
	name := "test_" + lab.ID()
	db, err := lab.DB(t.Context(), name, true, 6)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, e := db.Exec(ctx, "DROP SCHEMA "+name+" CASCADE"); e != nil {
			t.Error(e)
		}
	})
	return db, name
}
