package qlite

import (
	"errors"
	"fmt"
	"strings"

	"github.com/bool64/sqluct"
	"github.com/vearutop/gooselite"
	"github.com/vearutop/gooselite/iofs"
	_ "modernc.org/sqlite" // SQLite3 driver.
)

// Open opens SQLite database file at path (creating it if needed) and applies Migrations.
//
// The pool is limited to a single connection, so all statements are serialized and there is no SQLITE_BUSY
// between them. Use a dedicated file for the queue. Use ":memory:" for tests.
//
// Migrations are applied with gooselite, which has process-wide dialect and logger settings.
func Open(path string) (*sqluct.Storage, error) {
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}

	st, err := sqluct.Open("sqlite", path+sep+"_time_format=sqlite&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, fmt.Errorf("qlite: open %s: %w", path, err)
	}

	st.DB().SetMaxOpenConns(1)
	st.DB().SetMaxIdleConns(1)

	if err := gooselite.SetDialect("sqlite3"); err != nil {
		return nil, errors.Join(fmt.Errorf("qlite: set migrations dialect: %w", err), st.DB().Close())
	}

	if err := iofs.Up(st.DB().DB, Migrations, "."); err != nil {
		return nil, errors.Join(fmt.Errorf("qlite: apply migrations: %w", err), st.DB().Close())
	}

	return st, nil
}
