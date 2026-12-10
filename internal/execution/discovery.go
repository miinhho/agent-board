package execution

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"golang.org/x/text/cases"
)

const maxDiscoveryPage = 100
const maxSummaryWaitKey = 1024

var executableFold = cases.Fold()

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

func (s *Service) SearchTasks(ctx context.Context, actor identity.Actor, workspaceID, executableQuery, token string, size int) ([]TaskListItem, string, error) {
	if !verifiedUser(actor) {
		return nil, "", ErrUnauthorized
	}
	query := strings.TrimSpace(executableQuery)
	if len(workspaceID) > 512 || len(query) > 512 || !utf8.ValidString(query) {
		return nil, "", ErrInvalid
	}
	query = executableFold.String(query)
	scope, _ := json.Marshal([4]string{actor.Namespace, actor.SubjectID, workspaceID, query})
	digest := sha256.Sum256(scope)
	filter := hex.EncodeToString(digest[:])
	after, size, err := discoveryPage("task-search", filter, token, size)
	if err != nil {
		return nil, "", err
	}
	tasks, next, err := s.store.SearchTasks(ctx, actor, workspaceID, query, after, size)
	return tasks, discoveryToken("task-search", filter, next), err
}

func (s *Service) GetRunSummary(ctx context.Context, actor identity.Actor, id string) (RunSummary, error) {
	if !verifiedUser(actor) {
		return RunSummary{}, ErrUnauthorized
	}
	return s.store.GetRunSummary(ctx, actor, id)
}

func (s *Service) ListRunSummaries(ctx context.Context, actor identity.Actor, taskID, token string, size int) ([]RunSummary, []TaskListItem, string, error) {
	if !verifiedUser(actor) {
		return nil, nil, "", ErrUnauthorized
	}
	after, size, err := discoveryPage("runs", taskID, token, size)
	if err != nil {
		return nil, nil, "", err
	}
	runs, parents, next, err := s.store.ListRunSummaries(ctx, actor, taskID, after, size)
	return runs, parents, discoveryToken("runs", taskID, next), err
}

func (s *sqlStore) ListTasks(ctx context.Context, actor identity.Actor, workspaceID, after string, size int) ([]TaskListItem, string, error) {
	return s.SearchTasks(ctx, actor, workspaceID, "", after, size)
}

func (s *sqlStore) SearchTasks(ctx context.Context, actor identity.Actor, workspaceID, query, after string, size int) ([]TaskListItem, string, error) {
	var at int64
	if after != "" {
		if err := s.taskRow(ctx, actor, after, "created_at", false).Scan(&at); err != nil {
			return nil, "", cursorError(err)
		}
	}
	budget := size
	if workspaceID != "" || query != "" {
		// Decode existing specs instead of sending legacy JSON through differing SQL JSON parsers.
		budget = maxDiscoveryPage
	}
	stmt, args := s.taskDiscoveryQuery(actor, at, after, budget+1)
	rows, err := s.QueryContext(ctx, stmt, args...)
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
		if workspaceID != "" && task.Spec.WorkspaceID != workspaceID {
			continue
		}
		if query != "" && (len(task.Spec.Argv) == 0 || !strings.Contains(executableFold.String(task.Spec.Argv[0]), query)) {
			continue
		}
		tasks = append(tasks, taskListItem(task))
	}
	return tasks, "", rows.Err()
}

func (s *sqlStore) taskDiscoveryQuery(actor identity.Actor, at int64, after string, limit int) (string, []any) {
	stmt := `SELECT ` + taskColumns + ` FROM execution_tasks WHERE namespace = ? AND owner = ?`
	args := []any{s.value(actor.Namespace), s.value(actor.SubjectID)}
	if s.driver != "" {
		// Hashes make full-length server identities indexable; raw comparison remains authoritative.
		stmt += ` AND namespace_hash = ? AND owner_hash = ?`
		args = append(args, s.key(actor.Namespace), s.key(actor.SubjectID))
	}
	if after != "" {
		if s.driver == "mysql" {
			// MySQL doesn't extend this index range past the equality prefix for a row inequality.
			stmt += ` AND (created_at < ? OR (created_at = ? AND id < ?))`
			args = append(args, at, at, s.value(after))
		} else {
			stmt += ` AND (created_at, id) < (?, ?)`
			args = append(args, at, s.value(after))
		}
	}
	return stmt + ` ORDER BY created_at DESC, id DESC LIMIT ?`, append(args, limit)
}

const taskDiscoveryIndex = "execution_tasks_discovery"

func ensureTaskDiscoveryIndex(ctx context.Context, q queries) error {
	catalog := `SELECT 1 FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'execution_tasks' AND name = ?`
	keys := `namespace, owner, created_at, id`
	create := `CREATE INDEX IF NOT EXISTS `
	if q.driver != "" {
		keys = `namespace_hash, owner_hash, created_at, id`
		catalog = `SELECT 1 FROM pg_catalog.pg_indexes
			WHERE schemaname = current_schema() AND tablename = 'execution_tasks' AND indexname = ?`
	}
	if q.driver == "mysql" {
		create = `CREATE INDEX `
		catalog = `SELECT 1 FROM information_schema.statistics
			WHERE table_schema = DATABASE() AND table_name = 'execution_tasks' AND index_name = ? LIMIT 1`
	}
	var present int
	err := q.QueryRowContext(ctx, catalog, taskDiscoveryIndex).Scan(&present)
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	_, err = q.ExecContext(ctx, create+taskDiscoveryIndex+` ON execution_tasks (`+keys+`)`)
	return err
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

func (s *sqlStore) ListRunSummaries(ctx context.Context, actor identity.Actor, taskID, after string, size int) ([]RunSummary, []TaskListItem, string, error) {
	where := runSummaryOwner
	args := []any{s.value(actor.Namespace), s.value(actor.SubjectID)}
	if taskID != "" {
		if err := s.checkTaskOwner(ctx, actor, taskID, false); err != nil {
			return nil, nil, "", err
		}
		where += ` AND r.task_id = ?`
		args = append(args, s.value(taskID))
	}
	if after != "" {
		var at int64
		if err := s.QueryRowContext(ctx, `SELECT r.created_at`+runSummaryScope+where+` AND r.id = ?`, append(args, s.value(after))...).Scan(&at); err != nil {
			return nil, nil, "", cursorError(err)
		}
		where += ` AND (r.created_at < ? OR (r.created_at = ? AND r.id < ?))`
		args = append(args, at, at, s.value(after))
	}
	rows, err := s.QueryContext(ctx, runSummaryColumns+runSummaryScope+runSummaryStop+where+` ORDER BY r.created_at DESC, r.id DESC LIMIT ?`,
		append([]any{maxSummaryWaitKey, maxSummaryWaitKey}, append(args, size+1)...)...)
	if err != nil {
		return nil, nil, "", err
	}
	defer func() { _ = rows.Close() }()
	var runs []RunSummary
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

func (s *sqlStore) runPageParents(ctx context.Context, actor identity.Actor, runs []RunSummary) ([]TaskListItem, error) {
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
	rows, err := s.QueryContext(ctx, `SELECT `+taskColumns+` FROM execution_tasks WHERE namespace = ? AND owner = ? AND id IN (?`+
		strings.Repeat(", ?", len(seen)-1)+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	parents := make([]TaskListItem, 0, len(seen))
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		parents = append(parents, taskListItem(task))
	}
	return parents, rows.Err()
}

func cursorError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvalid
	}
	return err
}
