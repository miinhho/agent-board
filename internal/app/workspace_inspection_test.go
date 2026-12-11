package app

import (
	"context"
	"encoding/json"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestWorkspaceInspectionRecoversRecordedDeletion(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			var database *databaseSettings
			if driver != "sqlite" {
				database = &databaseSettings{Driver: driver, DSN: dbtest.DSN(t, driver)}
			}
			testWorkspaceInspection(t, database)
		})
	}
}

func testWorkspaceInspection(t *testing.T, database *databaseSettings) {
	t.Helper()
	const (
		id           = "recorded-binding"
		pendingID    = "unbound-reservation"
		providerID   = "exact-sandbox"
		providerPath = "/v1/sandboxes/" + providerID
		image        = "test:image"
		notQueried   = workspacev1.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_NOT_QUERIED
		present      = workspacev1.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_PRESENT
		absent       = workspacev1.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_ABSENT
		unavailable  = workspacev1.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_UNAVAILABLE
	)
	recordedExpiry := time.Now().UTC().Add(-time.Hour)
	providerExpiry := recordedExpiry.Add(2 * time.Hour)
	owner := fixtureCredential{
		Token: strings.Repeat("u", 32), Principal: identity.Actor{Namespace: "blue", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}},
	}
	otherOwner := identity.Actor{Namespace: owner.Principal.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "other"}}
	worker := identity.Actor{Namespace: owner.Principal.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	otherNamespace := owner.Principal
	otherNamespace.Namespace = "other"
	otherToken, workerToken := strings.Repeat("o", 32), strings.Repeat("w", 32)

	var getCalls, deleteCalls, getStatus atomic.Int32
	var wrongProviderID atomic.Bool
	getStatus.Store(http.StatusOK)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.RequestURI() == providerPath:
			getCalls.Add(1)
			if code := int(getStatus.Load()); code != http.StatusOK {
				http.Error(w, http.StatusText(code), code)
				return
			}
			returnedID := providerID
			if wrongProviderID.Load() {
				returnedID = "different-sandbox"
			}
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]any{"id": returnedID, "status": map[string]string{"state": "Running"}, "expiresAt": providerExpiry}); err != nil {
				t.Error(err)
			}
		case r.Method == http.MethodDelete && r.URL.RequestURI() == providerPath:
			deleteCalls.Add(1)
			// Acknowledgment does not change what GET returns until the fixture does.
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected provider request: %s %s", r.Method, r.URL.RequestURI())
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(provider.Close)
	assertCalls := func(t *testing.T, gets, deletes int32) {
		t.Helper()
		if actualGet, actualDelete := getCalls.Load(), deleteCalls.Load(); actualGet != gets || actualDelete != deletes {
			t.Fatalf("provider received GET=%d and DELETE=%d, want GET=%d and DELETE=%d", actualGet, actualDelete, gets, deletes)
		}
	}
	cfg := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), Workspace: &workspaceSettings{Database: database, URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: image},
	}, []fixtureCredential{owner, {otherToken, otherOwner}, {workerToken, worker}})
	fixtureMember(&cfg, otherNamespace)
	seedWorkspaceInspection(t, cfg, owner.Principal, id, pendingID, image, providerID, recordedExpiry)

	namespace := owner.Principal.Namespace
	inspect := func(t *testing.T, client workspacev1.WorkspaceServiceClient, ctx context.Context, observe, deleted bool, want workspacev1.WorkspaceProviderObservationStatus) {
		t.Helper()
		started := time.Now()
		response, err := client.InspectWorkspace(ctx, &workspacev1.InspectWorkspaceRequest{Namespace: namespace, WorkspaceId: id, ObserveProvider: observe})
		mustWork(t, err)
		binding := response.GetWorkspace()
		if binding.GetId() != id || binding.GetImage() != image || binding.GetDeletionRecorded() != deleted || !binding.GetRecordedExpiresAt().AsTime().Equal(recordedExpiry) {
			t.Fatalf("unexpected durable binding: %v", binding)
		}
		finished := time.Now()
		readAt := response.GetBindingReadAt().AsTime()
		if readAt.Before(started) || readAt.After(finished) {
			t.Fatalf("binding read timestamp outside its request: %v", response.GetBindingReadAt())
		}
		observation := response.GetProviderObservation()
		if observation == nil || observation.GetStatus() != want {
			t.Fatalf("provider observation = %v, want %v", observation, want)
		}
		if want == notQueried {
			if observation.GetCheckedAt() != nil {
				t.Fatalf("unattempted provider observation has a timestamp: %v", observation)
			}
		} else if checkedAt := observation.GetCheckedAt().AsTime(); checkedAt.Before(readAt) || checkedAt.After(finished) {
			t.Fatalf("provider check timestamp outside its attempt: %v", observation)
		}
		if want == present {
			if observation.GetProviderState() != "Running" || !observation.GetProviderExpiresAt().AsTime().Equal(providerExpiry) {
				t.Fatalf("lost the provider's raw state or expiry: %v", observation)
			}
		} else if observation.GetProviderState() != "" || observation.GetProviderExpiresAt() != nil {
			t.Fatalf("provider fields set without a present resource: %v", observation)
		}
	}

	if !t.Run("expire-and-drop-delete-reply", func(t *testing.T) {
		role := startRole(t, Workspace, cfg)
		const dropped = "discarded successful DeleteWorkspace reply"
		conn, err := dialService(role.listener.Addr().String(), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, request, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			err := invoke(ctx, method, request, reply, conn, opts...)
			if err == nil && method == workspacev1.WorkspaceService_DeleteWorkspace_FullMethodName {
				return status.Error(codes.Unavailable, dropped)
			}
			return err
		}))
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, conn.Close()) })
		client := workspacev1.NewWorkspaceServiceClient(conn)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		ownerCtx := rpcauth.Outgoing(ctx, owner.Token)

		inspect(t, client, ownerCtx, false, false, notQueried)
		page, err := client.ListWorkspaces(ownerCtx, &workspacev1.ListWorkspacesRequest{Namespace: namespace})
		mustWork(t, err)
		wantSummary := &workspacev1.WorkspaceSummary{Id: id, Image: image, RecordedExpiresAt: timestamppb.New(recordedExpiry)}
		if summaries := page.GetWorkspaces(); len(summaries) != 1 || !proto.Equal(summaries[0], wantSummary) {
			t.Fatalf("inventory did not return the original summary: %v", page)
		}
		for _, tc := range []struct {
			name, token, namespace, id string
			code                       codes.Code
		}{
			{"unknown", owner.Token, namespace, "unknown-binding", codes.NotFound},
			{"unbound", owner.Token, namespace, pendingID, codes.NotFound},
			{"other owner", otherToken, namespace, id, codes.NotFound},
			{"other admitted namespace", owner.Token, otherNamespace.Namespace, id, codes.NotFound},
			{"unadmitted namespace", otherToken, otherNamespace.Namespace, id, codes.PermissionDenied},
			{"workload", workerToken, namespace, id, codes.PermissionDenied},
			{"unauthenticated", "", namespace, id, codes.Unauthenticated},
		} {
			callCtx := ctx
			if tc.token != "" {
				callCtx = rpcauth.Outgoing(ctx, tc.token)
			}
			_, err := client.InspectWorkspace(callCtx, &workspacev1.InspectWorkspaceRequest{Namespace: tc.namespace, WorkspaceId: tc.id, ObserveProvider: true})
			if status.Code(err) != tc.code {
				t.Fatalf("%s inspect = %v, want %v", tc.name, err, tc.code)
			}
		}
		if _, err := client.GetWorkspace(ownerCtx, &workspacev1.GetWorkspaceRequest{Namespace: namespace, WorkspaceId: id}); status.Code(err) != codes.NotFound {
			t.Fatalf("active Get accepted an expired binding: %v", err)
		}
		if _, err := client.RunCommand(ownerCtx, &workspacev1.RunCommandRequest{Namespace: namespace, WorkspaceId: id, Argv: []string{"program"}}); status.Code(err) != codes.NotFound {
			t.Fatalf("Run accepted an expired binding: %v", err)
		}
		assertCalls(t, 0, 0)

		inspect(t, client, ownerCtx, true, false, present)
		assertCalls(t, 1, 0)
		getStatus.Store(http.StatusNotFound)
		inspect(t, client, ownerCtx, true, false, absent)
		assertCalls(t, 2, 0)
		getStatus.Store(http.StatusServiceUnavailable)
		inspect(t, client, ownerCtx, true, false, unavailable)
		assertCalls(t, 3, 0)
		getStatus.Store(http.StatusOK)
		wrongProviderID.Store(true)
		inspect(t, client, ownerCtx, true, false, unavailable)
		assertCalls(t, 4, 0)
		wrongProviderID.Store(false)

		_, err = client.DeleteWorkspace(ownerCtx, &workspacev1.DeleteWorkspaceRequest{Namespace: namespace, WorkspaceId: id})
		if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != dropped {
			t.Fatalf("expected loss of the committed deletion reply, got %v", err)
		}
		assertCalls(t, 4, 1)
	}) {
		return
	}

	t.Run("reopen-with-provider-unavailable", func(t *testing.T) {
		getStatus.Store(http.StatusServiceUnavailable)
		client := workspacev1.NewWorkspaceServiceClient(testConnection(t, startRole(t, Workspace, cfg)))
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		ownerCtx := rpcauth.Outgoing(ctx, owner.Token)
		inspect(t, client, ownerCtx, false, true, notQueried)
		assertCalls(t, 4, 1)

		page, err := client.ListWorkspaces(ownerCtx, &workspacev1.ListWorkspacesRequest{Namespace: namespace})
		mustWork(t, err)
		if len(page.GetWorkspaces()) != 0 {
			t.Fatalf("inventory exposed the deleted binding: %v", page)
		}
		assertCalls(t, 4, 1)

		getStatus.Store(http.StatusOK)
		inspect(t, client, ownerCtx, true, true, present)
		assertCalls(t, 5, 1)
		getStatus.Store(http.StatusNotFound)
		inspect(t, client, ownerCtx, true, true, absent)
		assertCalls(t, 6, 1)
	})
}

func seedWorkspaceInspection(t *testing.T, cfg serviceSettings, owner identity.Actor, id, pendingID, image, providerID string, expiry time.Time) {
	t.Helper()
	settings, err := config.Resolve(Config{Role: Workspace, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, cfg)})
	mustWork(t, err)
	db := settings.Databases[Workspace]
	mustWork(t, prepareDatabaseDir(db))
	store, err := openConfiguredWorkspaceStore(t.Context(), db)
	mustWork(t, err)
	defer func() { mustWork(t, store.Close()) }()
	for _, recordID := range []string{id, pendingID} {
		reserved, err := store.Reserve(t.Context(), workspace.Record{ID: recordID, Owner: owner, Image: image, Request: workspace.CreateRequest{OperationID: recordID}})
		mustWork(t, err)
		if !reserved {
			t.Fatalf("fixture could not reserve %q", recordID)
		}
	}
	_, err = store.Bind(t.Context(), id, workspace.Runtime{ID: providerID, ExpiresAt: expiry})
	mustWork(t, err)
}
