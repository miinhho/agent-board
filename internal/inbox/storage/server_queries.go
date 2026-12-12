package storage

import (
	"context"
	"database/sql"
	"time"

	"github.com/miinhho/agent-board/internal/inbox/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/inbox/storage/internal/postgresgen"
)

// Both server engines use the same storage operations and row layout. Adapt
// their generated signatures here without sharing driver locks or SQL text.
type serverQueries struct {
	mysql    *mysqlgen.Queries
	postgres *postgresgen.Queries
}

func (q serverQueries) lockNamespace(ctx context.Context, p postgresgen.LockNamespaceParams) (int64, error) {
	if q.postgres != nil {
		return q.postgres.LockNamespace(ctx, p)
	}
	return q.mysql.LockNamespace(ctx, mysqlgen.LockNamespaceParams(p))
}

func (q serverQueries) ensureNamespace(ctx context.Context, p postgresgen.LockNamespaceParams) error {
	if q.postgres != nil {
		return q.postgres.EnsureNamespace(ctx, postgresgen.EnsureNamespaceParams(p))
	}
	return q.mysql.EnsureNamespace(ctx, mysqlgen.EnsureNamespaceParams(p))
}

func (q serverQueries) insertMessage(ctx context.Context, p postgresgen.InsertMessageParams) (int64, error) {
	if q.postgres != nil {
		return q.postgres.InsertMessage(ctx, p)
	}
	return q.mysql.InsertMessage(ctx, mysqlgen.InsertMessageParams(p))
}

func (q serverQueries) matchMessage(ctx context.Context, p postgresgen.MatchMessageParams) (int32, error) {
	if q.postgres != nil {
		return q.postgres.MatchMessage(ctx, p)
	}
	return q.mysql.MatchMessage(ctx, mysqlgen.MatchMessageParams(p))
}

func (q serverQueries) fanOut(ctx context.Context, p postgresgen.FanOutParams) error {
	if q.postgres != nil {
		return q.postgres.FanOut(ctx, p)
	}
	return q.mysql.FanOut(ctx, mysqlgen.FanOutParams(p))
}

func (q serverQueries) findSubscription(ctx context.Context, p postgresgen.FindSubscriptionParams) (postgresgen.FindSubscriptionRow, error) {
	if q.postgres != nil {
		return q.postgres.FindSubscription(ctx, p)
	}
	row, err := q.mysql.FindSubscription(ctx, mysqlgen.FindSubscriptionParams(p))
	return postgresgen.FindSubscriptionRow(row), err
}

func (q serverQueries) insertSubscription(ctx context.Context, p postgresgen.InsertSubscriptionParams) error {
	if q.postgres != nil {
		return q.postgres.InsertSubscription(ctx, p)
	}
	return q.mysql.InsertSubscription(ctx, mysqlgen.InsertSubscriptionParams(p))
}

func (q serverQueries) lockSubscription(ctx context.Context, p postgresgen.LockSubscriptionParams) (postgresgen.LockSubscriptionRow, error) {
	if q.postgres != nil {
		return q.postgres.LockSubscription(ctx, p)
	}
	row, err := q.mysql.LockSubscription(ctx, mysqlgen.LockSubscriptionParams(p))
	return postgresgen.LockSubscriptionRow(row), err
}

func (q serverQueries) probeClaim(ctx context.Context, p postgresgen.ProbeClaimParams) (postgresgen.ProbeClaimRow, error) {
	if q.postgres != nil {
		return q.postgres.ProbeClaim(ctx, p)
	}
	row, err := q.mysql.ProbeClaim(ctx, mysqlgen.ProbeClaimParams(p))
	return postgresgen.ProbeClaimRow{WorkloadID: row.WorkloadID, Eligible: row.Eligible != 0}, err
}

func (q serverQueries) now(ctx context.Context) (time.Time, error) {
	var micros int64
	var err error
	if q.postgres != nil {
		micros, err = q.postgres.Clock(ctx)
	} else {
		micros, err = q.mysql.Clock(ctx)
	}
	return time.UnixMicro(micros).UTC(), err
}

func (q serverQueries) claim(ctx context.Context, sub int64, now time.Time) (postgresgen.ClaimRow, error) {
	if q.postgres != nil {
		return q.postgres.Claim(ctx, postgresgen.ClaimParams{
			SubscriptionID: sub, NowSeconds: now.Unix(), NowNanos: int32(now.Nanosecond()),
		})
	}
	row, err := q.mysql.Claim(ctx, mysqlgen.ClaimParams{
		SubscriptionID: sub, NowSeconds: now.Unix(), NowSeconds_2: now.Unix(), NowNanos: int64(now.Nanosecond()),
	})
	return postgresgen.ClaimRow(row), err
}

func (q serverQueries) writeLease(ctx context.Context, id []byte, token string, expiresAt time.Time) error {
	seconds := leaseSeconds(expiresAt)
	nanos := sql.NullInt32{Int32: int32(expiresAt.Nanosecond()), Valid: true}
	if q.postgres != nil {
		return q.postgres.WriteLease(ctx, postgresgen.WriteLeaseParams{
			Token: []byte(token), ExpiresSeconds: seconds, ExpiresNanos: nanos, ID: id,
		})
	}
	return q.mysql.WriteLease(ctx, mysqlgen.WriteLeaseParams{
		Token: presentText(token), ExpiresSeconds: seconds, ExpiresNanos: nanos, ID: id,
	})
}

func (q serverQueries) currentLease(ctx context.Context, sub int64, id []byte, token string) (time.Time, error) {
	var row postgresgen.CurrentLeaseRow
	var err error
	if q.postgres != nil {
		row, err = q.postgres.CurrentLease(ctx, postgresgen.CurrentLeaseParams{SubscriptionID: sub, ID: id, Token: []byte(token)})
	} else {
		var result mysqlgen.CurrentLeaseRow
		result, err = q.mysql.CurrentLease(ctx, mysqlgen.CurrentLeaseParams{SubscriptionID: sub, ID: id, Token: presentText(token)})
		row = postgresgen.CurrentLeaseRow(result)
	}
	return time.Unix(row.ExpiresSeconds.Int64, int64(row.ExpiresNanos.Int32)), err
}

func (q serverQueries) settle(ctx context.Context, id []byte, state, reason string, stale bool) error {
	if q.postgres != nil {
		var note []byte
		if !stale {
			note = []byte(reason)
		}
		return q.postgres.Settle(ctx, postgresgen.SettleParams{State: state, Reason: note, ID: id})
	}
	return q.mysql.Settle(ctx, mysqlgen.SettleParams{State: state, Reason: sql.NullString{String: reason, Valid: !stale}, ID: id})
}
