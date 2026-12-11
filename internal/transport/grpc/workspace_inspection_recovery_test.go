package grpctransport_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestWorkspaceInspectionRecoversRecordedDeletion(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			if driver == "sqlite" {
				path := filepath.Join(t.TempDir(), "workspace.sqlite")
				testWorkspaceInspection(t, func(ctx context.Context) (workspaceInspectionStore, error) {
					return workspacestorage.OpenSQLite(ctx, path)
				})
				return
			}
			dsn := dbtest.DSN(t, driver)
			testWorkspaceInspection(t, func(ctx context.Context) (workspaceInspectionStore, error) {
				return workspacestorage.OpenServerStore(ctx, driver, dsn)
			})
		})
	}
}

type workspaceInspectionStore interface {
	workspace.Store
	Close() error
	SetProvider(context.Context, string) error
}

func testWorkspaceInspection(t *testing.T, open func(context.Context) (workspaceInspectionStore, error)) {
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
	owner := identity.Actor{Namespace: "blue", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
	otherOwner := identity.Principal{Kind: identity.User, SubjectID: "other"}
	worker := identity.Principal{Kind: identity.Workload, SubjectID: "worker"}
	ownerToken, otherToken, workerToken := strings.Repeat("u", 32), strings.Repeat("o", 32), strings.Repeat("w", 32)
	const otherNamespace = "other"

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
	openStore := func(t *testing.T) workspaceInspectionStore {
		t.Helper()
		store, err := open(t.Context())
		check(t, err)
		t.Cleanup(func() { check(t, store.Close()) })
		return store
	}
	seedWorkspaceInspection(t, open, owner, id, pendingID, image, providerID, recordedExpiry)

	startReceiver := func(t *testing.T, opts ...grpc.DialOption) workspacev1.WorkspaceServiceClient {
		t.Helper()
		store := openStore(t)
		check(t, store.SetProvider(t.Context(), "opensandbox"))
		adapter, err := opensandbox.New(opensandbox.Config{URL: provider.URL, AllowLoopbackHTTP: true})
		check(t, err)
		service, err := workspace.NewService(store, adapter, workspace.Config{
			DefaultImage: image, DefaultTTL: 15 * time.Minute, MaxTTL: time.Hour,
		})
		check(t, err)
		t.Cleanup(service.StopObservers)
		server, policy := configuredWireServer(t, []auth.Credential{
			{Token: ownerToken, Principal: owner.Principal},
			{Token: otherToken, Principal: otherOwner},
			{Token: workerToken, Principal: worker},
		}, map[string]identity.Membership{
			owner.Namespace: {Members: []identity.Principal{owner.Principal, otherOwner, worker}},
			otherNamespace:  {Members: []identity.Principal{owner.Principal}},
		})
		workspacev1.RegisterWorkspaceServiceServer(server, grpctransport.NewWorkspaceServer(service, nil, policy))
		connect, _ := listenWireServer(t, server)
		return workspacev1.NewWorkspaceServiceClient(connect(insecure.NewCredentials(), opts...))
	}

	namespace := owner.Namespace
	inspect := func(t *testing.T, client workspacev1.WorkspaceServiceClient, ctx context.Context, observe, deleted bool, want workspacev1.WorkspaceProviderObservationStatus) {
		t.Helper()
		started := time.Now()
		response, err := client.InspectWorkspace(ctx, &workspacev1.InspectWorkspaceRequest{Namespace: namespace, WorkspaceId: id, ObserveProvider: observe})
		check(t, err)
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
		const dropped = "discarded successful DeleteWorkspace reply"
		client := startReceiver(t, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, request, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			err := invoke(ctx, method, request, reply, conn, opts...)
			if err == nil && method == workspacev1.WorkspaceService_DeleteWorkspace_FullMethodName {
				return status.Error(codes.Unavailable, dropped)
			}
			return err
		}))
		ctx := wireTestContext(t)
		ownerCtx := rpcauth.Outgoing(ctx, ownerToken)

		inspect(t, client, ownerCtx, false, false, notQueried)
		page, err := client.ListWorkspaces(ownerCtx, &workspacev1.ListWorkspacesRequest{Namespace: namespace})
		check(t, err)
		wantSummary := &workspacev1.WorkspaceSummary{Id: id, Image: image, RecordedExpiresAt: timestamppb.New(recordedExpiry)}
		if summaries := page.GetWorkspaces(); len(summaries) != 1 || !proto.Equal(summaries[0], wantSummary) {
			t.Fatalf("inventory did not return the original summary: %v", page)
		}
		for _, tc := range []struct {
			name, token, namespace, id string
			code                       codes.Code
		}{
			{"unknown", ownerToken, namespace, "unknown-binding", codes.NotFound},
			{"unbound", ownerToken, namespace, pendingID, codes.NotFound},
			{"other owner", otherToken, namespace, id, codes.NotFound},
			{"other admitted namespace", ownerToken, otherNamespace, id, codes.NotFound},
			{"unadmitted namespace", otherToken, otherNamespace, id, codes.PermissionDenied},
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
		client := startReceiver(t)
		ctx := wireTestContext(t)
		ownerCtx := rpcauth.Outgoing(ctx, ownerToken)
		inspect(t, client, ownerCtx, false, true, notQueried)
		assertCalls(t, 4, 1)

		page, err := client.ListWorkspaces(ownerCtx, &workspacev1.ListWorkspacesRequest{Namespace: namespace})
		check(t, err)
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

func seedWorkspaceInspection(t *testing.T, open func(context.Context) (workspaceInspectionStore, error), owner identity.Actor, id, pendingID, image, providerID string, expiry time.Time) {
	t.Helper()
	store, err := open(t.Context())
	check(t, err)
	defer func() { check(t, store.Close()) }()
	for _, recordID := range []string{id, pendingID} {
		reserved, err := store.Reserve(t.Context(), workspace.Record{ID: recordID, Owner: owner, Image: image, Request: workspace.CreateRequest{OperationID: recordID}})
		check(t, err)
		if !reserved {
			t.Fatalf("fixture could not reserve %q", recordID)
		}
	}
	_, err = store.Bind(t.Context(), id, workspace.Runtime{ID: providerID, ExpiresAt: expiry})
	check(t, err)
}
