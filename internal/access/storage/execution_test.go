package storage

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestExecutionPairUsesOneSnapshot(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"disable_owner", "remove_workload_membership"} {
		t.Run(change, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "access.sqlite")
			reader, writer := openStore(t, path), openStore(t, path)
			admin, _ := enrollAdmin(t, writer, user("admin"))
			owner := user("owner")
			worker := identity.Principal{Kind: identity.Workload, SubjectID: "worker"}
			_, err := writer.CreateNamespace(ctx, admin, "namespace", "red")
			mustOK(t, err)
			for _, p := range []identity.Principal{owner, worker} {
				_, err := writer.CreatePrincipal(ctx, admin, "create-"+p.SubjectID, p)
				mustOK(t, err)
				_, err = writer.SetAssignment(ctx, admin, "assign-"+p.SubjectID, p, "red", access.Member)
				mustOK(t, err)
			}
			now := time.Now().UTC()
			cred := issue(t, writer, admin, "worker-token", worker, access.CredentialSpec{Label: "worker", ExpiresAt: now.Add(time.Hour)})

			reading, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			held := sync.OnceFunc(func() {
				close(reading)
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
			// An expiring credential consults the clock after scanning the real row.
			reader.now = func() time.Time {
				held()
				return now
			}
			type decision struct {
				pair access.ExecutionPairAdmission
				err  error
			}
			read := make(chan decision, 1)
			go func() {
				pair, err := reader.AdmitExecutionPair(ctx, cred.Bearer, "red", owner.SubjectID, worker.SubjectID)
				read <- decision{pair, err}
			}()
			select {
			case <-reading:
			case out := <-read:
				t.Fatalf("decision returned before the credential read barrier: %v", out.err)
			case <-ctx.Done():
				t.Fatal("credential read barrier not reached")
			}
			switch change {
			case "disable_owner":
				_, err = writer.DisablePrincipal(ctx, admin, "disable-owner", owner)
			case "remove_workload_membership":
				_, err = writer.RemoveAssignment(ctx, admin, "remove-worker", worker, "red")
			}
			mustOK(t, err)
			unblock()
			select {
			case out := <-read:
				mustOK(t, out.err)
				want := access.ExecutionPairAdmission{AuthorityID: reader.AuthorityID(), Namespace: "red", OwnerID: owner.SubjectID, WorkloadID: worker.SubjectID}
				if out.pair != want {
					t.Fatalf("held decision = %+v, want %+v", out.pair, want)
				}
			case <-ctx.Done():
				t.Fatal("held decision did not finish")
			}
			_, err = reader.AdmitExecutionPair(ctx, cred.Bearer, "red", owner.SubjectID, worker.SubjectID)
			wantError(t, err, access.ErrPermissionDenied)
		})
	}
}
