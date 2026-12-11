package integration

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
)

func TestPackagedTypeScriptAccess(t *testing.T) {
	node, consumer := os.Getenv("AGENT_BOARD_ACCESS_SDK_NODE"), os.Getenv("AGENT_BOARD_ACCESS_SDK_CONSUMER")
	if node == "" && consumer == "" {
		t.Skip("run with npm run test:access")
	}
	if node == "" || consumer == "" {
		t.Fatal("installed SDK fixture requires both executable and consumer")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	fixture := newInstalledFixture(t)
	principal := identity.Principal{Kind: identity.User, SubjectID: "access-sdk-admin"}
	bearer := access.GenerateBearer()
	authority := seedSDKAccess(t, ctx, filepath.Join(fixture.dir, "access"), principal, bearer, "")
	// The joined Inbox uses a distinct authority but recognizes the same bearer
	// and principal. Its caller discovery is not an Access management endpoint.
	const inboxAccess = "inbox-access"
	inboxAuthority := seedSDKAccess(t, ctx, filepath.Join(fixture.dir, inboxAccess), principal, bearer, "inbox-sdk")
	public := fixture.listener("access", "localhost")
	inboxPublic := fixture.listener("inbox-access")
	inbox := fixture.listener("inbox", "localhost")
	inboxDoc := installedSDKInboxDocument(inboxAuthority, inboxPublic, inbox)
	inboxDoc.Access["database"] = installedDatabase(inboxAccess)
	fixture.start(ctx, fixture.writeJSON("access.json", installedAccessDocument(authority, public)))
	fixture.start(ctx, fixture.writeJSON("inbox.json", inboxDoc))
	awaitSDKReceiver(t, ctx, fixture, public, bearer, authority)
	awaitSDKReceiver(t, ctx, fixture, inbox, bearer, inboxAuthority)

	cmd := exec.CommandContext(ctx, node, consumer)
	cmd.Env = append(os.Environ(),
		"AB_ACCESS_ADDRESS="+sdkTLSAddress(t, public.GRPC),
		"AB_INBOX_ADDRESS="+sdkTLSAddress(t, inbox.GRPC),
		"AB_INBOX_AUTHORITY="+inboxAuthority,
		"AB_ACCESS_CA="+filepath.Join(fixture.dir, installedRootFile),
		"AB_ACCESS_TOKEN="+bearer,
		"AB_ACCESS_AUTHORITY="+authority,
		"AB_ACCESS_SUBJECT="+principal.SubjectID,
	)
	if output, err := cmd.CombinedOutput(); err != nil {
		redact := strings.NewReplacer(bearer, "[redacted]", authority, "[redacted]", inboxAuthority, "[redacted]")
		t.Fatalf("installed Access SDK consumer: %v\n%s", err, redact.Replace(string(output)))
	}
}

func seedSDKAccess(t *testing.T, ctx context.Context, dir string, principal identity.Principal, bearer, namespace string) string {
	t.Helper()
	path := filepath.Join(dir, "access.sqlite")
	lock, err := sqlitestate.Hold(path)
	mustWork(t, err)
	defer func() { mustWork(t, lock.Close()) }()
	store, err := accessstorage.OpenSQLite(ctx, path)
	mustWork(t, err)
	defer func() { mustWork(t, store.Close()) }()
	authority := store.AuthorityID()
	out, err := store.Bootstrap(ctx, access.BootstrapIntent{
		AuthorityID: authority, RequestID: "sdk-fixture", Principal: principal, CredentialID: "sdk-fixture-admin",
	}, bearer)
	mustWork(t, err)
	if out.State != access.BootstrapCommitted {
		t.Fatal("fixture credential did not enroll")
	}
	if namespace != "" {
		_, err = store.CreateNamespace(ctx, bearer, "inbox-namespace", namespace)
		mustWork(t, err)
		_, err = store.SetAssignment(ctx, bearer, "inbox-member", principal, namespace, access.Member)
		mustWork(t, err)
	}
	return authority
}
