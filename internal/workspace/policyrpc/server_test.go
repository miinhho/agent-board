package policyrpc_test

import (
	"context"
	"crypto/x509"
	"path/filepath"
	"testing"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/testharness/workspacepolicy"
	sdk "github.com/miinhho/agent-board/sdk/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestWorkspaceCreatePolicyTLSRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fixture, err := workspacepolicy.New(filepath.Join(t.TempDir(), "workspace.sqlite"))
	check(t, err)
	t.Cleanup(fixture.Close)
	server, err := fixture.Listen(ctx)
	check(t, err)
	t.Cleanup(func() { check(t, server.Close()) })
	ns := workspacepolicy.Namespace
	operator := connect(t, server, fixture, ns, fixture.OperatorToken)
	if got, err := operator.GetCreatePolicy(ctx); err != nil || got != nil {
		t.Fatalf("unset policy: %+v, %v", got, err)
	}
	_, err = operator.Create(ctx, "unconfigured", sdk.WorkspaceOptions{Image: workspacepolicy.OldImage, TTL: time.Minute})
	wantStatus(t, err, codes.FailedPrecondition)
	oldSpec := sdk.WorkspaceCreatePolicySpec{DefaultImage: workspacepolicy.OldImage, AllowedImages: []string{workspacepolicy.OldImage}, DefaultTTL: time.Minute, MaxTTL: time.Minute}
	newSpec := sdk.WorkspaceCreatePolicySpec{DefaultImage: workspacepolicy.NewImage, AllowedImages: []string{workspacepolicy.NewImage}, DefaultTTL: 2 * time.Minute, MaxTTL: 2 * time.Minute}
	for _, caller := range []struct{ namespace, token string }{
		{ns, fixture.GuestToken}, {"east", fixture.OperatorToken}, {ns, fixture.WorkloadToken},
	} {
		unprivileged := connect(t, server, fixture, caller.namespace, caller.token)
		_, err = unprivileged.GetCreatePolicy(ctx)
		wantStatus(t, err, codes.PermissionDenied)
		_, err = unprivileged.SetCreatePolicy(ctx, "initialize", 0, oldSpec)
		wantStatus(t, err, codes.PermissionDenied)
	}
	east := connect(t, server, fixture, "east", fixture.OperatorToken)
	_, err = east.Create(ctx, "crossed-namespace", sdk.WorkspaceOptions{})
	wantStatus(t, err, codes.FailedPrecondition)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(fixture.RootPEM) {
		t.Fatal("could not load fixture trust")
	}
	rawConn, err := grpc.NewClient(server.Address, grpc.WithTransportCredentials(credentials.NewClientTLSFromCert(roots, "")))
	check(t, err)
	t.Cleanup(func() { check(t, rawConn.Close()) })
	raw := wire.NewWorkspaceCreatePolicyServiceClient(rawConn)
	_, err = raw.GetCreatePolicy(ctx, &wire.GetCreatePolicyRequest{Namespace: ns})
	wantStatus(t, err, codes.Unauthenticated)
	malformed := &wire.SetCreatePolicyRequest{Namespace: ns, RequestId: "malformed", Spec: &wire.CreatePolicySpec{DefaultTtl: &durationpb.Duration{Nanos: 1}}}
	_, err = raw.SetCreatePolicy(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+fixture.GuestToken), malformed)
	wantStatus(t, err, codes.PermissionDenied)
	_, err = raw.SetCreatePolicy(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+fixture.OperatorToken), malformed)
	wantStatus(t, err, codes.InvalidArgument)
	zero := int64(0)
	malformed.ExpectedRevision = &zero
	malformed.Spec = &wire.CreatePolicySpec{
		DefaultImage: workspacepolicy.OldImage, AllowedImages: []string{workspacepolicy.OldImage},
		DefaultTtl: &durationpb.Duration{Seconds: 60, Nanos: 1}, MaxTtl: durationpb.New(time.Minute),
	}
	_, err = raw.SetCreatePolicy(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+fixture.OperatorToken), malformed)
	wantStatus(t, err, codes.InvalidArgument)

	initial, err := operator.SetCreatePolicy(ctx, "initialize", 0, oldSpec)
	check(t, err)
	if initial.Namespace != ns || initial.RequestID != "initialize" || initial.Policy.Revision != 1 || initial.ExpectedRevision != 0 {
		t.Fatalf("initial typed receipt: %+v", initial)
	}
	old, err := operator.Create(ctx, "existing", sdk.WorkspaceOptions{})
	check(t, err)
	fixture.AuthorityUnavailable.Store(true)
	_, err = operator.GetCreatePolicy(ctx)
	wantStatus(t, err, codes.Unavailable)
	_, err = operator.SetCreatePolicy(ctx, "outage-edit", 1, newSpec)
	wantStatus(t, err, codes.Unavailable)
	fixture.AuthorityUnavailable.Store(false)
	updated, err := operator.SetCreatePolicy(ctx, "change", 1, newSpec)
	check(t, err)
	if updated.Policy.Revision != 2 || updated.Policy.Spec.DefaultImage != workspacepolicy.NewImage {
		t.Fatalf("policy did not take effect: %+v", updated)
	}
	_, err = operator.SetCreatePolicy(ctx, "outage-edit", 1, newSpec)
	wantStatus(t, err, codes.Aborted)
	_, err = operator.SetCreatePolicy(ctx, "change", 1, oldSpec)
	wantStatus(t, err, codes.AlreadyExists)
	check(t, server.Close())

	restarted, err := fixture.Listen(ctx)
	check(t, err)
	t.Cleanup(func() { check(t, restarted.Close()) })
	client := connect(t, restarted, fixture, ns, fixture.OperatorToken)
	current, err := client.GetCreatePolicy(ctx)
	check(t, err)
	if current == nil || current.Revision != 2 || current.Spec.DefaultTTL != 2*time.Minute || current.Spec.DefaultImage != workspacepolicy.NewImage {
		t.Fatalf("policy did not survive reopen: %+v", current)
	}
	receipt, err := client.SetCreatePolicy(ctx, "initialize", 0, oldSpec)
	check(t, err)
	if receipt.Policy.Revision != 1 || receipt.Policy.Spec.DefaultImage != workspacepolicy.OldImage {
		t.Fatalf("retry did not recover original receipt: %+v", receipt)
	}
	page, err := client.List(ctx, sdk.WorkspaceListOptions{})
	check(t, err)
	if len(page.Workspaces) != 1 || page.Workspaces[0].ID != old.ID || page.Workspaces[0].Image != workspacepolicy.OldImage || !page.Workspaces[0].RecordedExpiresAt.Equal(old.ExpiresAt) {
		t.Fatalf("policy edit changed recorded binding or expiry: %+v", page.Workspaces)
	}
	replay, err := client.Create(ctx, "existing", sdk.WorkspaceOptions{})
	check(t, err)
	if replay.ID != old.ID || !replay.ExpiresAt.Equal(old.ExpiresAt) {
		t.Fatalf("create replay did not recover the original binding: %+v", replay)
	}
	fresh, err := client.Create(ctx, "fresh", sdk.WorkspaceOptions{})
	check(t, err)
	creates := fixture.Creations()
	if fresh.ID == old.ID || len(creates) != 2 || creates[0].Image != workspacepolicy.OldImage || creates[0].TTL != time.Minute || creates[1].Image != workspacepolicy.NewImage || creates[1].TTL != 2*time.Minute {
		t.Fatalf("provider did not observe exactly the original and changed policy: %+v", creates)
	}
}

func connect(t *testing.T, server *workspacepolicy.Server, fixture *workspacepolicy.Fixture, namespace, token string) *sdk.Workspaces {
	t.Helper()
	client, err := sdk.New(sdk.Config{Namespace: namespace, Endpoint: sdk.Endpoint{
		Target: server.Address, Token: token, TLS: sdk.TLS{RootCAPEM: fixture.RootPEM},
	}})
	check(t, err)
	t.Cleanup(func() { check(t, client.Close()) })
	return client.Workspaces
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantStatus(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("expected %s, got %v", code, err)
	}
}
