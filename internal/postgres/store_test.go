package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestMapWriteErr_UniqueViolationRetries(t *testing.T) {
	t.Parallel()
	err := mapWriteErr(&pgconn.PgError{Code: "23505"})
	if !errors.Is(err, errPersistRetry) {
		t.Fatalf("unique violation err=%v", err)
	}
	other := mapWriteErr(&pgconn.PgError{Code: "23502"})
	if errors.Is(other, errPersistRetry) {
		t.Fatal("non-unique error became a retry")
	}
	plain := mapWriteErr(fmt.Errorf("down"))
	if errors.Is(plain, errPersistRetry) {
		t.Fatal("plain error became a retry")
	}
}
