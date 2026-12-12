package storage

import (
	"context"
	"database/sql"
	"errors"
	"github.com/miinhho/agent-board/internal/execution"
	"strconv"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func (s *sqlStore) ListTasks(ctx context.Context, actor identity.Actor, workspaceID, after string, size int) ([]execution.TaskListItem, string, error) {
	return s.SearchTasks(ctx, actor, workspaceID, "", after, size)
}

func (s *sqlStore) SearchTasks(ctx context.Context, actor identity.Actor, workspaceID, query, after string, size int) ([]execution.TaskListItem, string, error) {
	var at int64
	if after != "" {
		if err := s.one(ctx, qTaskCreatedAt, s.value(after), s.value(actor.Namespace), s.value(actor.SubjectID)).Scan(&at); err != nil {
			return nil, "", cursorError(err)
		}
	}
	budget := size
	if workspaceID != "" || query != "" {
		// Decode existing specs instead of sending legacy JSON through differing SQL JSON parsers.
		budget = execution.MaxDiscoveryPage
	}
	stmt, args := s.taskDiscoveryQuery(actor, at, after, budget+1)
	rows, err := s.conn.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = rows.Close() }()
	var tasks []execution.TaskListItem
	var last string
	for scanned := 0; rows.Next(); scanned++ {
		if scanned == budget || len(tasks) == size {
			return tasks, last, nil
		}
		task, err := scanTask(rows)
		if err != nil {
			return nil, "", err
		}
		last = task.ID
		if workspaceID != "" && task.Spec.WorkspaceID != workspaceID {
			continue
		}
		if query != "" && (len(task.Spec.Argv) == 0 || !strings.Contains(execution.FoldExecutable(task.Spec.Argv[0]), query)) {
			continue
		}
		tasks = append(tasks, task.ListItem())
	}
	return tasks, "", rows.Err()
}

func (s *sqlStore) taskDiscoveryQuery(actor identity.Actor, at int64, after string, limit int) (string, []any) {
	statement := qListTasks
	args := []any{s.value(actor.Namespace), s.value(actor.SubjectID)}
	if s.driver != "" {
		// Hashes make full-length server identities indexable; raw comparison remains authoritative.
		args = append(args, s.key(actor.Namespace), s.key(actor.SubjectID))
	}
	if after != "" {
		statement = qSeekTasks
		if s.driver == "mysql" {
			// MySQL does not extend the index range for a row inequality.
			args = append(args, at)
		}
		args = append(args, at, s.value(after))
	}
	return s.statement(statement), append(args, limit)
}

func scanRunSummary(row scanner) (execution.RunSummary, error) {
	var r execution.RunSummary
	var created, deadline, finished int64
	var waitKey []byte
	err := row.Scan(&r.ID, &r.TaskID, &r.Status, &created, &deadline, &finished, &r.ExitCode,
		&r.CommandStop, &r.HasCheckpoint, &waitKey, &r.WaitKeyOmitted)
	if err != nil {
		return execution.RunSummary{}, asNotFound(err)
	}
	r.CreatedAt, r.Deadline, r.FinishedAt = instant(created), instant(deadline), instant(finished)
	r.WaitKey = string(waitKey)
	return r, nil
}

func (s *sqlStore) GetRunSummary(ctx context.Context, actor identity.Actor, id string) (execution.RunSummary, error) {
	return scanRunSummary(s.one(ctx, qRunSummary,
		execution.MaxSummaryWaitKey, execution.MaxSummaryWaitKey, s.value(actor.Namespace), s.value(actor.SubjectID), s.value(id)))
}

func (s *sqlStore) ListRunSummaries(ctx context.Context, actor identity.Actor, taskID, after string, size int) ([]execution.RunSummary, []execution.TaskListItem, string, error) {
	statement, cursor := qListRunSummaries, qRunSummaryCursor
	args := []any{s.value(actor.Namespace), s.value(actor.SubjectID)}
	if taskID != "" {
		if err := s.checkTaskOwner(ctx, actor, taskID, false); err != nil {
			return nil, nil, "", err
		}
		statement, cursor = qListRunSummariesForTask, qTaskRunSummaryCursor
		args = append(args, s.value(taskID))
	}
	if after != "" {
		var at int64
		if err := s.one(ctx, cursor, append(args, s.value(after))...).Scan(&at); err != nil {
			return nil, nil, "", cursorError(err)
		}
		statement = qListRunSummariesAfter
		if taskID != "" {
			statement = qListRunSummariesForTaskAfter
		}
		args = append(args, at, at, s.value(after))
	}
	rows, err := s.many(ctx, statement,
		append([]any{execution.MaxSummaryWaitKey, execution.MaxSummaryWaitKey}, append(args, size+1)...)...)
	if err != nil {
		return nil, nil, "", err
	}
	defer func() { _ = rows.Close() }()
	var runs []execution.RunSummary
	var next string
	for rows.Next() {
		if len(runs) == size {
			next = runs[len(runs)-1].ID
			break
		}
		r, err := scanRunSummary(rows)
		if err != nil {
			return nil, nil, "", err
		}
		runs = append(runs, r)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, "", err
	}
	if err := rows.Err(); err != nil {
		return nil, nil, "", err
	}
	parents, err := s.runPageParents(ctx, actor, runs)
	return runs, parents, next, err
}

func (s *sqlStore) runPageParents(ctx context.Context, actor identity.Actor, runs []execution.RunSummary) ([]execution.TaskListItem, error) {
	if len(runs) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(runs))
	args := make([]any, 0, len(runs)+2)
	args = append(args, s.value(actor.Namespace), s.value(actor.SubjectID))
	for _, run := range runs {
		if _, ok := seen[run.TaskID]; !ok {
			seen[run.TaskID] = struct{}{}
			args = append(args, s.value(run.TaskID))
		}
	}
	rows, err := s.conn.QueryContext(ctx, expandIDList(s.statement(qTaskSummaryParents), s.driver, 3, len(seen)), args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	parents := make([]execution.TaskListItem, 0, len(seen))
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		parents = append(parents, task.ListItem())
	}
	return parents, rows.Err()
}

func cursorError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return execution.ErrInvalid
	}
	return err
}

// Expand a bounded list's generated placeholder, never interpolate ID values.
func expandIDList(statement, driver string, first, count int) string {
	if count == 1 {
		return statement
	}
	if driver != "postgres" {
		return strings.Replace(statement, "IN (?)", "IN (?"+strings.Repeat(", ?", count-1)+")", 1)
	}
	marker := "$" + strconv.Itoa(first)
	var parameters strings.Builder
	parameters.WriteString(marker)
	for i := first + 1; i < first+count; i++ {
		parameters.WriteString(", $")
		parameters.WriteString(strconv.Itoa(i))
	}
	return strings.Replace(statement, "IN ("+marker+")", "IN ("+parameters.String()+")", 1)
}
