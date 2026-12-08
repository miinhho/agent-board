package workspace_test

import (
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/workspace"
)

func TestStoreProviderCannotReinterpretRecords(t *testing.T) {
	for _, tc := range []struct {
		name, provider, other string
		legacy                bool
	}{{"legacy pending create", "opensandbox", "cubesandbox", true}, {"new cube", "cubesandbox", "opensandbox", false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "workspace.sqlite")
			store, err := workspace.OpenSQLite(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			if tc.legacy {
				ok, err := store.Reserve(ctx, workspace.Record{ID: "pending", Owner: owner, Request: workspace.CreateRequest{OperationID: "operation"}, Image: "image"})
				if err != nil || !ok {
					t.Fatalf("reserve=%v err=%v", ok, err)
				}
				if err = store.SetProvider(ctx, tc.other); err == nil {
					t.Fatal("reinterpreted an unmarked reservation on another provider")
				}
			}
			if err := store.SetProvider(ctx, tc.provider); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store, err = workspace.OpenSQLite(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = store.Close() }()
			if err := store.SetProvider(ctx, tc.other); err == nil {
				t.Fatal("provider identity lost on reopen")
			}
			if err := store.SetProvider(ctx, tc.provider); err != nil {
				t.Fatal(err)
			}
		})
	}
}
