package grpctransport_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func TestInspectExactCommandRuntime(t *testing.T) {
	const namespace, capability, permission = "tenant", "marker", "run.marker"
	const grantRef, secret, destination = "private-grant-ref", "private-fixture-credential-for-runtime-only", "https://unused-private-destination.invalid/read"
	const input = `{"type":"object","additionalProperties":false}`
	const output = `{"type":"object","properties":{"marker":{"type":"string"}},"required":["marker"],"additionalProperties":false}`
	const privateDescription = "private-command-description"
	actors := make([]identity.Actor, 4)
	for n, subject := range []string{"operator", "no-gateway-grant", "no-runtime-grant", "member"} {
		actors[n] = identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: subject}}
	}
	credentialFile := filepath.Join(t.TempDir(), "private-token-file")
	mustWork(t, os.WriteFile(credentialFile, []byte(secret), 0600))
	bindings := make(map[string]toolruntime.Binding)
	artifacts := make(map[string]toolruntime.Artifact)
	var runtimes []config.RegisteredRuntimeSettings
	for _, revision := range []string{"r1", "r2"} {
		file, err := filepath.Abs(filepath.Join("..", "..", "toolruntime", "testdata", "inspection-"+revision+".wasm"))
		mustWork(t, err)
		source, err := os.ReadFile(file)
		mustWork(t, err)
		artifact := toolruntime.Artifact{Path: filepath.Join(t.TempDir(), "private-guest-path.wasm"), SHA256: fmt.Sprintf("%x", sha256.Sum256(source)), Runtime: toolruntime.HandlerRuntime, Handler: "fixed_marker"}
		mustWork(t, os.WriteFile(artifact.Path, source, 0600))
		if revision == "r1" {
			artifact.Credential = grantRef
		}
		binding := toolruntime.Binding{Namespace: namespace, CapabilityID: capability, CapabilityRevision: revision, CommandID: "registered-marker", CommandRevision: artifact.Revision()}
		runtimes = append(runtimes, config.RegisteredRuntimeSettings{
			Namespace: namespace, CapabilityID: capability, CapabilityRevision: revision, Artifact: artifact,
			Policy: config.ApprovedCommandPolicy{ID: binding.CommandID, Revision: binding.CommandRevision, Namespaces: []string{namespace}, Description: privateDescription, InputSchema: []byte(input), OutputSchema: []byte(output)},
		})
		bindings[revision], artifacts[revision] = binding, artifact
	}
	grants := map[string]toolruntime.Grant{
		grantRef: {Binding: bindings["r1"], Destination: destination, TokenFile: credentialFile, Subjects: []toolruntime.Subject{
			{User: "operator"}, {User: "no-gateway-grant"}, {User: "member"},
		}},
	}
	handoffs := make(chan toolruntime.Binding, 8)
	router := activateApprovedRuntimeFixture(t, runtimes, grants, func(binding toolruntime.Binding) { handoffs <- binding })
	client, store := approvedRuntimeGateway(t, router)
	// The serving router must report the activated bytes, not reread the locator.
	for _, artifact := range artifacts {
		mustWork(t, os.Remove(artifact.Path))
	}
	ctx := func(n int) context.Context {
		if n == len(actors) {
			return t.Context()
		}
		return approvedRuntimeActorContext(t.Context(), actors[n], n < 3)
	}
	for _, revision := range []string{"r1", "r2"} {
		binding := bindings[revision]
		_, err := client.PutCapability(ctx(0), &gatewayv1.PutCapabilityRequest{Namespace: namespace, Capability: &gatewayv1.Capability{
			Id: capability, Revision: revision, Permission: permission, InputSchemaJson: []byte(input), OutputSchemaJson: []byte(output),
			Command: &gatewayv1.CommandTarget{Id: binding.CommandID, Revision: binding.CommandRevision},
		}})
		mustWork(t, err)
	}
	// A durable registry revision can outlive its deployment approval.
	mustWork(t, store.PutCapability(t.Context(), namespace, gateway.Capability{
		ID: capability, Revision: "r3", Permission: permission, InputSchema: input, OutputSchema: output,
		Command: &gateway.CommandTarget{ID: bindings["r1"].CommandID, Revision: bindings["r1"].CommandRevision},
	}))
	for _, n := range []int{0, 2, 3} {
		_, err := client.SetGrant(ctx(0), &gatewayv1.SetGrantRequest{Namespace: namespace, Allowed: true, Grant: &gatewayv1.Grant{
			PrincipalKind: "user", SubjectId: actors[n].SubjectID, Permission: permission,
		}})
		mustWork(t, err)
	}
	inspect := func(n int, revision string) (*gatewayv1.InspectCommandRevisionResponse, error) {
		return client.InspectCommandRevision(ctx(n), &gatewayv1.InspectCommandRevisionRequest{Namespace: namespace, CapabilityId: capability, Revision: revision})
	}
	invoke := func(n int, revision string) (*gatewayv1.InvokeCapabilityResponse, error) {
		return client.InvokeCapability(ctx(n), &gatewayv1.InvokeCapabilityRequest{Namespace: namespace, CapabilityId: capability, Revision: revision, InputJson: []byte(`{}`)})
	}
	checkHandoffs := func(t *testing.T, want ...toolruntime.Binding) {
		t.Helper()
		var got []toolruntime.Binding
		for len(handoffs) > 0 {
			got = append(got, <-handoffs)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("WASM handoffs = %+v, want %+v", got, want)
		}
	}
	wasm := func(revision string, allowed bool) *gatewayv1.InspectCommandRevisionResponse {
		binding, artifact := bindings[revision], artifacts[revision]
		return &gatewayv1.InspectCommandRevisionResponse{
			Command:         &gatewayv1.CommandTarget{Id: binding.CommandID, Revision: binding.CommandRevision},
			DeploymentMatch: gatewayv1.CommandDeploymentMatch_COMMAND_DEPLOYMENT_MATCH_WASM,
			WasmRuntime:     artifact.Runtime, WasmArtifactSha256: artifact.SHA256, InvocationAllowed: allowed,
		}
	}
	t.Run("inspect and refresh without dispatch", func(t *testing.T) {
		for _, revision := range []string{"r1", "r2", "r1", "r2"} {
			got, err := inspect(0, revision)
			mustWork(t, err)
			assertInspectionWire(t, got, wasm(revision, true), privateDescription, grantRef, secret, destination, "private-token-file", "private-guest-path", "fixed_marker", "no-gateway-grant")
			checkHandoffs(t)
		}
	})
	t.Run("one authorized exact handoff", func(t *testing.T) {
		got, err := invoke(0, "r1")
		mustWork(t, err)
		if got.GetFailed() || string(got.GetOutputJson()) != `{"marker":"r1"}` {
			t.Fatalf("wrong invocation receipt: %v", got)
		}
		checkHandoffs(t, bindings["r1"])
	})
	for _, test := range []struct {
		name     string
		caller   int
		revision string
		want     *gatewayv1.InspectCommandRevisionResponse
	}{
		{"no exact binding", 0, "r3", &gatewayv1.InspectCommandRevisionResponse{Command: wasm("r1", true).Command, DeploymentMatch: gatewayv1.CommandDeploymentMatch_COMMAND_DEPLOYMENT_MATCH_NONE}},
		{"denied by Gateway grant", 1, "r1", wasm("r1", false)},
		{"denied by runtime grant", 2, "r1", wasm("r1", false)},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := inspect(test.caller, test.revision)
			mustWork(t, err)
			assertInspectionWire(t, got, test.want)
			checkHandoffs(t)
			result, err := invoke(test.caller, test.revision)
			if result != nil || status.Code(err) != codes.NotFound || status.Convert(err).Message() != "gateway resource not found" {
				t.Fatalf("expected opaque NotFound, got %v: %v", result, err)
			}
			checkHandoffs(t)
		})
	}
	t.Run("non-operators receive no metadata", func(t *testing.T) {
		if got, err := inspect(3, "r1"); got != nil || status.Code(err) != codes.PermissionDenied {
			t.Fatalf("unauthorized inspection: %v, %v", got, err)
		}
		if got, err := inspect(4, "r1"); got != nil || status.Code(err) != codes.Unauthenticated {
			t.Fatalf("unauthenticated inspection: %v, %v", got, err)
		}
		checkHandoffs(t)
		got, err := invoke(3, "r1")
		mustWork(t, err)
		if got.GetFailed() || string(got.GetOutputJson()) != `{"marker":"r1"}` {
			t.Fatalf("ordinary member invocation changed: %v", got)
		}
		checkHandoffs(t, bindings["r1"])
	})
	for _, test := range []struct {
		revision string
		code     codes.Code
	}{{"", codes.InvalidArgument}, {"missing", codes.NotFound}} {
		if got, err := inspect(0, test.revision); got != nil || status.Code(err) != test.code {
			t.Fatalf("inspect %q: %v, %v", test.revision, got, err)
		}
	}
	checkHandoffs(t)
}

func assertInspectionWire(t *testing.T, got, want *gatewayv1.InspectCommandRevisionResponse, private ...string) {
	t.Helper()
	if !proto.Equal(got, want) {
		t.Fatalf("inspection wire allowlist mismatch: got %v, want %v", got, want)
	}
	wire, err := protojson.Marshal(got)
	mustWork(t, err)
	for _, sentinel := range private {
		if strings.Contains(string(wire), sentinel) {
			t.Fatalf("inspection leaked private sentinel %q", sentinel)
		}
	}
}
