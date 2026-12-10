package execution

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const maxDiscoveryPage = 100
const maxSummaryWaitKey = 1024

type TaskListItem struct {
	ID, WorkspaceID, Executable string
	ScheduleKind                ScheduleKind
	CreatedAt                   time.Time
	WorkspaceIDOmitted          bool
}

func taskListItem(task Task) TaskListItem {
	item := TaskListItem{ID: task.ID, ScheduleKind: task.Spec.Schedule.Kind, CreatedAt: task.CreatedAt}
	if len(task.Spec.WorkspaceID) > 512 {
		item.WorkspaceIDOmitted = true
	} else {
		item.WorkspaceID = task.Spec.WorkspaceID
	}
	if len(task.Spec.Argv) != 0 {
		name := task.Spec.Argv[0]
		if len(name) > 256 {
			n := 253
			for !utf8.RuneStart(name[n]) {
				n--
			}
			name = name[:n] + "…"
		}
		item.Executable = name
	}
	return item
}

type RunSummary struct {
	ID, TaskID, CommandStop, WaitKey string
	Status                           RunStatus
	CreatedAt, Deadline, FinishedAt  time.Time
	ExitCode                         *int
	HasCheckpoint, WaitKeyOmitted    bool
}

func (r Run) Summary() RunSummary {
	out := RunSummary{
		ID: r.ID, TaskID: r.TaskID, Status: r.Status, CreatedAt: r.CreatedAt,
		Deadline: r.Deadline, FinishedAt: r.FinishedAt, ExitCode: r.ExitCode,
		CommandStop: r.CommandStop, HasCheckpoint: len(r.Checkpoint) != 0,
	}
	if len(r.WaitKey) > maxSummaryWaitKey {
		out.WaitKeyOmitted = true
	} else {
		out.WaitKey = r.WaitKey
	}
	return out
}

type discoveryCursor struct {
	Collection, Filter, ID string
}

func discoveryPage(collection, filter, token string, size int) (string, int, error) {
	if size == 0 {
		size = 50
	}
	if size < 1 || size > maxDiscoveryPage || len(token) > 8192 || len(filter) > 512 {
		return "", 0, ErrInvalid
	}
	if token == "" {
		return "", size, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	var cursor discoveryCursor
	if err != nil || json.Unmarshal(raw, &cursor) != nil || cursor.Collection != collection || cursor.Filter != filter || cursor.ID == "" {
		return "", 0, ErrInvalid
	}
	return cursor.ID, size, nil
}

func discoveryToken(collection, filter, id string) string {
	if id == "" {
		return ""
	}
	raw, _ := json.Marshal(discoveryCursor{Collection: collection, Filter: filter, ID: id})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func (s *Service) ListTasks(ctx context.Context, actor identity.Actor, workspaceID, token string, size int) ([]TaskListItem, string, error) {
	if !verifiedUser(actor) {
		return nil, "", ErrUnauthorized
	}
	after, size, err := discoveryPage("tasks", workspaceID, token, size)
	if err != nil {
		return nil, "", err
	}
	tasks, next, err := s.store.ListTasks(ctx, actor, workspaceID, after, size)
	return tasks, discoveryToken("tasks", workspaceID, next), err
}

func (s *Service) GetRunSummary(ctx context.Context, actor identity.Actor, id string) (RunSummary, error) {
	if !verifiedUser(actor) {
		return RunSummary{}, ErrUnauthorized
	}
	return s.store.GetRunSummary(ctx, actor, id)
}

func (s *Service) ListRunSummaries(ctx context.Context, actor identity.Actor, taskID, token string, size int) ([]RunSummary, string, error) {
	if !verifiedUser(actor) {
		return nil, "", ErrUnauthorized
	}
	after, size, err := discoveryPage("runs", taskID, token, size)
	if err != nil {
		return nil, "", err
	}
	runs, next, err := s.store.ListRunSummaries(ctx, actor, taskID, after, size)
	return runs, discoveryToken("runs", taskID, next), err
}

func (s *sqlStore) ListTasks(ctx context.Context, actor identity.Actor, workspaceID, after string, size int) ([]TaskListItem, string, error) {
	stmt := `SELECT ` + taskColumns + ` FROM execution_tasks WHERE namespace = ? AND owner = ?`
	args := []any{s.value(actor.Namespace), s.value(actor.SubjectID)}
	if after != "" {
		var at int64
		if err := s.taskRow(ctx, actor, after, "created_at", false).Scan(&at); err != nil {
			return nil, "", cursorError(err)
		}
		stmt += ` AND (created_at < ? OR (created_at = ? AND id < ?))`
		args = append(args, at, at, s.value(after))
	}
	budget := size
	if workspaceID != "" {
		// Decode existing specs instead of sending legacy JSON through differing SQL JSON parsers.
		budget = maxDiscoveryPage
	}
	rows, err := s.QueryContext(ctx, stmt+` ORDER BY created_at DESC, id DESC LIMIT ?`, append(args, budget+1)...)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = rows.Close() }()
	var tasks []TaskListItem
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
		if workspaceID == "" || task.Spec.WorkspaceID == workspaceID {
			tasks = append(tasks, taskListItem(task))
		}
	}
	return tasks, "", rows.Err()
}

const runSummaryScope = ` FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id`
const runSummaryStop = ` LEFT JOIN execution_command_stops cs ON cs.run_id = r.id`
const runSummaryOwner = ` WHERE t.namespace = ? AND t.owner = ?`
const runSummaryColumns = `SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= ? THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > ?`

func scanRunSummary(row scanner) (RunSummary, error) {
	var r RunSummary
	var created, deadline, finished int64
	var waitKey []byte
	err := row.Scan(&r.ID, &r.TaskID, &r.Status, &created, &deadline, &finished, &r.ExitCode,
		&r.CommandStop, &r.HasCheckpoint, &waitKey, &r.WaitKeyOmitted)
	if err != nil {
		return RunSummary{}, asNotFound(err)
	}
	r.CreatedAt, r.Deadline, r.FinishedAt = instant(created), instant(deadline), instant(finished)
	r.WaitKey = string(waitKey)
	return r, nil
}

func (s *sqlStore) GetRunSummary(ctx context.Context, actor identity.Actor, id string) (RunSummary, error) {
	return scanRunSummary(s.QueryRowContext(ctx, runSummaryColumns+runSummaryScope+runSummaryStop+runSummaryOwner+` AND r.id = ?`,
		maxSummaryWaitKey, maxSummaryWaitKey, s.value(actor.Namespace), s.value(actor.SubjectID), s.value(id)))
}

func (s *sqlStore) ListRunSummaries(ctx context.Context, actor identity.Actor, taskID, after string, size int) ([]RunSummary, string, error) {
	where := runSummaryOwner
	args := []any{s.value(actor.Namespace), s.value(actor.SubjectID)}
	if taskID != "" {
		if err := s.checkTaskOwner(ctx, actor, taskID, false); err != nil {
			return nil, "", err
		}
		where += ` AND r.task_id = ?`
		args = append(args, s.value(taskID))
	}
	if after != "" {
		var at int64
		if err := s.QueryRowContext(ctx, `SELECT r.created_at`+runSummaryScope+where+` AND r.id = ?`, append(args, s.value(after))...).Scan(&at); err != nil {
			return nil, "", cursorError(err)
		}
		where += ` AND (r.created_at < ? OR (r.created_at = ? AND r.id < ?))`
		args = append(args, at, at, s.value(after))
	}
	rows, err := s.QueryContext(ctx, runSummaryColumns+runSummaryScope+runSummaryStop+where+` ORDER BY r.created_at DESC, r.id DESC LIMIT ?`,
		append([]any{maxSummaryWaitKey, maxSummaryWaitKey}, append(args, size+1)...)...)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = rows.Close() }()
	var runs []RunSummary
	for rows.Next() {
		if len(runs) == size {
			return runs, runs[len(runs)-1].ID, nil
		}
		r, err := scanRunSummary(rows)
		if err != nil {
			return nil, "", err
		}
		runs = append(runs, r)
	}
	return runs, "", rows.Err()
}

func cursorError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvalid
	}
	return err
}
