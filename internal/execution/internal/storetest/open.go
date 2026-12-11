// Package storetest lets Execution's white-box tests observe the pool and clock
// without exposing either through the production storage or service API.
package storetest

import (
	"context"
	"database/sql"
	"time"
)

type key struct{}

type Fixture struct {
	DB    *sql.DB
	Clock func() time.Time
	// UsePool installs a driver-level fault injector over an already verified database.
	UsePool *sql.DB
}

func WithFixture(ctx context.Context, fixture *Fixture) context.Context {
	return context.WithValue(ctx, key{}, fixture)
}

func Configure(ctx context.Context, db *sql.DB, now func() time.Time) (*sql.DB, func() time.Time, error) {
	fixture, _ := ctx.Value(key{}).(*Fixture)
	if fixture == nil {
		return db, now, nil
	}
	if fixture.UsePool != nil {
		if err := db.Close(); err != nil {
			return nil, nil, err
		}
		db = fixture.UsePool
	}
	fixture.DB = db
	if fixture.Clock != nil {
		now = fixture.Clock
	}
	return db, now, nil
}
