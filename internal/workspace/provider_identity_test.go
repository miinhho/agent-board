package workspace_test

import (
	"testing"

	"github.com/miinhho/agent-board/internal/workspace"
)

func TestStoreProviderCannotReinterpretRecords(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, db storeFixture) {
		ctx := t.Context()
		store := db.open(t)
		requireError(t, store.SetProvider(ctx, "cubesandbox"), nil)
		won, err := store.Reserve(ctx, workspace.Record{ID: "pending", Owner: owner, Request: workspace.CreateRequest{OperationID: "operation"}, Image: "image"})
		if err != nil || !won {
			t.Fatalf("reserve=%v err=%v", won, err)
		}
		closeWorkspace(t, store)
		store = db.open(t)
		if err := store.SetProvider(ctx, "opensandbox"); err == nil {
			t.Fatal("reopening the store let a different provider take over an unresolved create")
		}
		requireError(t, store.SetProvider(ctx, "cubesandbox"), nil)
	})
}
