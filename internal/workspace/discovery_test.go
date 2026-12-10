package workspace_test

import (
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
)

func TestWorkspaceDiscovery(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, db storeFixture) {
		ctx := testContext(t)
		store := db.open(t)
		other, foreign := owner, owner
		other.SubjectID, foreign.Namespace = "another-user", "another-namespace"
		expired := time.Now().UTC().Add(-time.Hour)
		later := expired.Add(2 * time.Hour)
		insert := func(id string, actor identity.Actor, expiry time.Time, deleted bool) {
			t.Helper()
			record := workspace.Record{ID: id, Owner: actor, Request: workspace.CreateRequest{OperationID: id}, Image: policy.DefaultImage}
			ok, err := store.Reserve(ctx, record)
			requireError(t, err, nil)
			if !ok {
				t.Fatalf("could not reserve %s", id)
			}
			if !expiry.IsZero() {
				_, err = store.Bind(ctx, id, workspace.Runtime{ID: "runtime-" + id, ExpiresAt: expiry})
				requireError(t, err, nil)
			}
			if deleted {
				requireError(t, store.MarkDeleted(ctx, id), nil)
			}
		}
		insert("d", owner, later, false)
		insert("a", owner, expired, false)
		insert("b", owner, later, true)
		insert("c", other, later, false)
		insert("e", foreign, later, false)
		insert("f", owner, time.Time{}, false)
		closeWorkspace(t, store)

		// Discovery must work without consulting any provider, even on an expired binding.
		store = db.open(t)
		svc, err := workspace.NewService(store, nil, policy)
		requireError(t, err, nil)
		t.Cleanup(svc.StopObservers)
		page, cursor, err := svc.List(ctx, owner, "", 1)
		requireError(t, err, nil)
		if len(page) != 1 || page[0].ID != "a" || page[0].Image != policy.DefaultImage || !page[0].RecordedExpiresAt.Equal(expired) || cursor != "a" {
			t.Fatalf("first page and cursor = %+v, %q", page, cursor)
		}
		requireError(t, store.MarkDeleted(ctx, cursor), nil)
		page, cursor, err = svc.List(ctx, owner, cursor, 1)
		requireError(t, err, nil)
		if len(page) != 1 || page[0].ID != "d" || !page[0].RecordedExpiresAt.Equal(later) || cursor != "" {
			t.Fatalf("page after a deleted cursor = %+v, %q", page, cursor)
		}
		for actor, id := range map[identity.Actor]string{owner: "d", other: "c", foreign: "e"} {
			page, cursor, err := svc.List(ctx, actor, "", 0)
			requireError(t, err, nil)
			if len(page) != 1 || page[0].ID != id || cursor != "" {
				t.Fatalf("scope %v received %+v, cursor %q", actor, page, cursor)
			}
		}
		for _, limit := range []int{-1, 101} {
			_, _, err = svc.List(ctx, owner, "", limit)
			requireError(t, err, workspace.ErrInvalidArgument)
		}
		for _, after := range []string{"a\x00", strings.Repeat("a", 256)} {
			_, _, err = svc.List(ctx, owner, after, 1)
			requireError(t, err, workspace.ErrInvalidArgument)
		}
		worker := owner
		worker.Kind = identity.Workload
		_, _, err = svc.List(ctx, worker, "", 1)
		requireError(t, err, workspace.ErrUnauthorized)
	})
}
