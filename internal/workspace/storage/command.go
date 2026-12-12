package storage

import (
	"context"
	"crypto/sha256"

	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/sqlitegen"
)

func (s *baseStore) ReserveCommand(ctx context.Context, workspaceID, attemptID string) (bool, error) {
	if s.sqlite != nil {
		n, err := s.sqlite.ReserveCommand(ctx, sqlitegen.ReserveCommandParams{WorkspaceID: workspaceID, AttemptID: attemptID})
		return n == 1, err
	}
	key := sha256.Sum256([]byte(attemptID))
	p := mysqlgen.ReserveCommandParams{WorkspaceID: []byte(workspaceID), AttemptKey: key[:]}
	if s.mysql != nil {
		n, err := s.mysql.ReserveCommand(ctx, p)
		if serverdb.IsMySQLDuplicate(err) {
			return false, nil
		}
		return n == 1, err
	}
	n, err := s.postgres.ReserveCommand(ctx, postgresgen.ReserveCommandParams(p))
	return n == 1, err
}

func (s *baseStore) BindCommand(ctx context.Context, workspaceID, attemptID, handle string) (bool, error) {
	if s.sqlite != nil {
		stopping, err := s.sqlite.BindCommand(ctx, sqlitegen.BindCommandParams{WorkspaceID: workspaceID, AttemptID: attemptID, Handle: handle})
		return stopping != 0, notFound(err)
	}
	key := sha256.Sum256([]byte(attemptID))
	p := mysqlgen.BindCommandParams{WorkspaceID: []byte(workspaceID), AttemptKey: key[:], Handle: []byte(handle)}
	var stopping bool
	err := s.write(ctx, func(q queries) error {
		var err error
		if q.mysql != nil {
			if err := requireRow(q.mysql.BindCommand(ctx, p)); err != nil {
				return err
			}
			stopping, err = q.mysql.ReadCommandStopping(ctx, mysqlgen.ReadCommandStoppingParams{WorkspaceID: p.WorkspaceID, AttemptKey: p.AttemptKey})
		} else {
			if err := requireRow(q.postgres.BindCommand(ctx, postgresgen.BindCommandParams(p))); err != nil {
				return err
			}
			stopping, err = q.postgres.ReadCommandStopping(ctx, postgresgen.ReadCommandStoppingParams{WorkspaceID: p.WorkspaceID, AttemptKey: p.AttemptKey})
		}
		return notFound(err)
	})
	return stopping, err
}

func (s *baseStore) StopCommand(ctx context.Context, workspaceID, attemptID string) (string, bool, error) {
	// Only inserting the stop fence proves no-start. An existing command
	// retains its handle and exit evidence, even if it has no handle yet.
	if s.sqlite != nil {
		r, err := s.sqlite.StopCommand(ctx, sqlitegen.StopCommandParams{WorkspaceID: workspaceID, AttemptID: attemptID})
		return r.Handle, r.Exited != 0, err
	}
	key := sha256.Sum256([]byte(attemptID))
	p := mysqlgen.StopCommandParams{WorkspaceID: []byte(workspaceID), AttemptKey: key[:]}
	var handle []byte
	var exited bool
	err := s.write(ctx, func(q queries) error {
		if q.mysql != nil {
			if err := q.mysql.StopCommand(ctx, p); err != nil {
				return err
			}
			r, err := q.mysql.ReadCommandEvidence(ctx, mysqlgen.ReadCommandEvidenceParams(p))
			handle, exited = r.Handle, r.Exited
			return err
		}
		if err := q.postgres.StopCommand(ctx, postgresgen.StopCommandParams(p)); err != nil {
			return err
		}
		r, err := q.postgres.ReadCommandEvidence(ctx, postgresgen.ReadCommandEvidenceParams(p))
		handle, exited = r.Handle, r.Exited
		return err
	})
	if err != nil {
		return "", false, err
	}
	return string(handle), exited, nil
}

func (s *baseStore) CommandExited(ctx context.Context, workspaceID, attemptID string) error {
	if s.sqlite != nil {
		return s.sqlite.CommandExited(ctx, sqlitegen.CommandExitedParams{WorkspaceID: workspaceID, AttemptID: attemptID})
	}
	key := sha256.Sum256([]byte(attemptID))
	p := mysqlgen.CommandExitedParams{WorkspaceID: []byte(workspaceID), AttemptKey: key[:]}
	if s.mysql != nil {
		return s.mysql.CommandExited(ctx, p)
	}
	return s.postgres.CommandExited(ctx, postgresgen.CommandExitedParams(p))
}
