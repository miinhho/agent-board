package execution

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"golang.org/x/text/cases"
)

const MaxDiscoveryPage = 100
const MaxSummaryWaitKey = 1024

var executableFold = cases.Fold()

func FoldExecutable(executable string) string { return executableFold.String(executable) }

type TaskListItem struct {
	ID, WorkspaceID, Executable string
	ScheduleKind                ScheduleKind
	CreatedAt                   time.Time
	WorkspaceIDOmitted          bool
}

func (task Task) ListItem() TaskListItem {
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
	if len(r.WaitKey) > MaxSummaryWaitKey {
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
	if size < 1 || size > MaxDiscoveryPage || len(token) > 8192 || len(filter) > 512 {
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
	query = FoldExecutable(query)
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
