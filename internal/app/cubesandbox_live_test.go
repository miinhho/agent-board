package app

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLiveCubeSandbox(t *testing.T) {
	const prefix = "AGENT_BOARD_TEST_CUBESANDBOX_"
	template := os.Getenv(prefix + "TEMPLATE")
	if template == "" {
		t.Skip("set AGENT_BOARD_TEST_CUBESANDBOX_TEMPLATE to opt into the real CubeSandbox test")
	}
	image := os.Getenv(prefix + "IMAGE")
	if image == "" || os.Getenv(prefix+"URL") == "" {
		t.Fatal("live CubeSandbox test requires the CubeAPI URL and digest-pinned template source IMAGE")
	}
	cfg := &workspaceSettings{Provider: "cubesandbox", URL: os.Getenv(prefix + "URL"), APIKey: os.Getenv(prefix + "KEY"), DefaultImage: template, DefaultTTL: "4m", Cube: &cubeSettings{Domain: os.Getenv(prefix + "DOMAIN"), ProxyURL: os.Getenv(prefix + "PROXY_URL"), Templates: map[string]string{image: template}}}
	t.Run("attempt-cancellation", func(t *testing.T) { verifyLiveSandboxCancellation(t, cfg, "running") })
	t.Run("restart-ownership-and-cleanup", func(t *testing.T) {
		user := identity.Principal{Kind: identity.User, TenantID: "cube", SubjectID: "owner"}
		other := user
		other.SubjectID = "other"
		token, otherToken := rand.Text()+rand.Text(), rand.Text()+rand.Text()
		settings := serviceSettings{DataDir: t.TempDir(), Workspace: cfg, Credentials: []auth.Credential{{Token: token, Principal: user}, {Token: otherToken, Principal: other}}}
		req := &workspacev1.CreateWorkspaceRequest{OperationId: rand.Text()}
		var id string
		t.Run("create", func(t *testing.T) {
			client := workspacev1.NewWorkspaceServiceClient(testConnection(t, startRole(t, Workspace, settings)))
			res, err := client.CreateWorkspace(outgoingCredential(t.Context(), token), req)
			mustWork(t, err)
			id = res.GetWorkspace().GetId()
			if id == "" {
				t.Fatal("missing workspace ID")
			}
		})
		if id == "" {
			t.FailNow()
		}
		client := workspacev1.NewWorkspaceServiceClient(testConnection(t, startRole(t, Workspace, settings)))
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		owner := outgoingCredential(ctx, token)
		deletion := &workspacev1.DeleteWorkspaceRequest{WorkspaceId: id}
		defer func() {
			c, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			_, err := client.DeleteWorkspace(outgoingCredential(c, token), deletion)
			mustWork(t, err)
		}()
		replay, err := client.CreateWorkspace(owner, req)
		mustWork(t, err)
		if replay.GetWorkspace().GetId() != id {
			t.Fatal("restart replay returned another workspace")
		}
		run := &workspacev1.RunCommandRequest{WorkspaceId: id, Argv: []string{"/bin/sh", "-c", `test "$1" = "$MATCH" && exit 23; exit 9`, "compare", `$(false) *; x`}, Env: map[string]string{"MATCH": `$(false) *; x`}}
		_, err = client.RunCommand(outgoingCredential(ctx, otherToken), run)
		if status.Code(err) != codes.NotFound {
			t.Fatalf("cross-owner run: %v", err)
		}
		result, err := client.RunCommand(owner, run)
		mustWork(t, err)
		if result.GetExitCode() != 23 {
			t.Fatalf("literal argv/env command exited %d", result.GetExitCode())
		}
		_, p, err := cfg.provider()
		mustWork(t, err)
		store, err := workspace.OpenSQLite(ctx, settings.database("workspace"))
		mustWork(t, err)
		record, err := store.FindWorkspace(ctx, user, id)
		mustWork(t, err)
		mustWork(t, store.Close())
		verifyCubeProxyRequiresToken(t, ctx, cfg.Cube, record.ProviderID)
		_, err = client.DeleteWorkspace(owner, deletion)
		mustWork(t, err)
		awaitLiveSandbox(t, ctx, "CubeAPI to report deletion", func() bool {
			_, err := p.Get(ctx, record.ProviderID)
			if errors.Is(err, workspace.ErrNotFound) {
				return true
			}
			mustWork(t, err)
			return false
		})
	})
	t.Run("bounded-private-output", func(t *testing.T) {
		_, p, err := cfg.provider()
		mustWork(t, err)
		svc, err := workspace.NewService(nil, p, workspace.Config{DefaultImage: template, DefaultTTL: time.Minute, MaxTTL: 4 * time.Minute})
		mustWork(t, err)
		defer svc.StopObservers()
		caller := identity.Principal{Kind: identity.User, TenantID: "cube", SubjectID: "approved"}
		marker := "/tmp/cube-probe-" + rand.Text()
		input := []byte(`{"message":"$(false) *; literal"}`)
		def := workspace.ApprovedCommandDefinition{Image: image, Argv: []string{"/bin/sh", "-c", `test ! -e "$0" || exit 19; touch "$0" && printf %s "$1"`, marker}, MaxInputBytes: 256, MaxOutputBytes: 256, Timeout: 30 * time.Second}
		// The second command must start in a new guest, without the first marker.
		for range 2 {
			out, err := svc.RunApprovedCommand(t.Context(), caller, def, input)
			mustWork(t, err)
			if string(out) != string(input) {
				t.Fatal("stdout changed literal JSON")
			}
		}
		def.MaxOutputBytes = 4
		out, err := svc.RunApprovedCommand(t.Context(), caller, def, input)
		if !errors.Is(err, workspace.ErrCommandOutputOverflow) || out != nil {
			t.Fatal("approved output was not rejected atomically at its limit")
		}
	})
}

// An actual successful command followed by 403 on the same guest route
// distinguishes private ingress from a missing guest or a misrouted proxy.
func verifyCubeProxyRequiresToken(t *testing.T, ctx context.Context, cfg *cubeSettings, opaque string) {
	t.Helper()
	var guest struct {
		ID string `json:"sandboxID"`
	}
	mustWork(t, json.Unmarshal([]byte(opaque), &guest))
	domain := cfg.Domain
	if domain == "" {
		domain = "cube.app"
	}
	host := "49983-" + guest.ID + "." + domain
	origin := cfg.ProxyURL
	if origin == "" {
		origin = "https://" + host
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(origin, "/")+"/process.Process/List", strings.NewReader("{}"))
	mustWork(t, err)
	request.Host = host
	request.SetBasicAuth("user", "")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Connect-Protocol-Version", "1")
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(request)
	mustWork(t, err)
	mustWork(t, response.Body.Close())
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("unauthenticated guest route returned HTTP %d, want 403", response.StatusCode)
	}
}
