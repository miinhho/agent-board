package app

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestGatewayConfiguredGrantAdapters(t *testing.T) {
	for _, mode := range []string{"joined", "split"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 16*time.Second)
			defer cancel()
			authority, adminBearer, operator, member, operatorBearer, memberBearer := configuredGrantTestAuthority(t, ctx)
			decision := &gatewayAdmission{
				authority: authority.AuthorityID(), source: authority,
				caller: func(ctx context.Context, bearer string) (*accessv1.GetCallerResponse, error) {
					return grpctransport.ReadAccessCaller(ctx, authority, bearer)
				},
			}
			var stopAccess func()
			if mode == "split" {
				address, _, cert, _, stop := startGatewayAdmissionReceiver(t, authority)
				remote := dialGatewayAdmission(t, address, authority.AuthorityID(), cert)
				decision.source, decision.caller, stopAccess = remote, remote.GetCaller, stop
			}
			var contacts atomic.Int32
			provider := httptest.NewUnstartedServer(http.NotFoundHandler())
			provider.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					contacts.Add(1)
				}
			}
			provider.StartTLS()
			t.Cleanup(provider.Close)
			gatewayA := startConfiguredGrantGateway(t, ctx, operator, member, decision)
			operatorCall := rpcauth.Outgoing(ctx, operatorBearer)
			memberCall := rpcauth.Outgoing(ctx, memberBearer)
			seedConfiguredGrantGateway(t, operatorCall, gatewayA.rpc, provider.URL, "a", member.SubjectID)

			read := func(call context.Context, req *gatewayv1.ReadConfiguredGrantContextRequest, want codes.Code) *gatewayv1.ReadConfiguredGrantContextResponse {
				t.Helper()
				result, err := gatewayA.rpc.ReadConfiguredGrantContext(call, req)
				if status.Code(err) != want || (want != codes.OK && result != nil) {
					t.Fatalf("configured grant RPC: result %v, error %v; want %s", result, err, want)
				}
				return result
			}
			binding := &gatewayv1.ConfiguredGrantBinding{PublicationId: "publication", Alias: "alias", CapabilityId: "tool"}
			request := &gatewayv1.ReadConfiguredGrantContextRequest{Namespace: "red", PageSize: 1, Source: &gatewayv1.ConfiguredGrantSource{
				Selector: &gatewayv1.ConfiguredGrantSource_Binding{Binding: binding},
			}}
			read(memberCall, request, codes.PermissionDenied)
			read(operatorCall, request, codes.InvalidArgument)
			binding.PublicRevision = proto.String("")
			first := read(operatorCall, request, codes.OK)
			returnedBinding := first.GetSource().GetBinding()
			if returnedBinding == nil || returnedBinding.PublicRevision == nil || !proto.Equal(returnedBinding, binding) ||
				first.GetPermission() != "legacy-a" || len(first.GetPrincipals()) != 1 || first.GetPrincipals()[0].GetSubjectId() != member.SubjectID || first.GetNextPageToken() == "" {
				t.Fatalf("explicit empty revision did not round-trip exactly: %v", first)
			}
			read(memberCall, request, codes.PermissionDenied)
			request.PageToken = first.GetNextPageToken()
			second := read(operatorCall, request, codes.OK)
			if len(second.GetPrincipals()) != 1 || second.GetPrincipals()[0].GetSubjectId() != "a-worker" || second.GetNextPageToken() != "" {
				t.Fatalf("not the correct continuation: %v", second)
			}
			_, err := gatewayA.rpc.PutCapability(operatorCall, grantFixtureMCP("", "legacy-updated"))
			mustWork(t, err)
			read(operatorCall, request, codes.Aborted)
			request.PageToken = ""
			binding.PublicRevision = proto.String("r1")
			read(operatorCall, request, codes.FailedPrecondition)
			binding.Alias = "versioned"
			if got := read(operatorCall, request, codes.OK).GetPermission(); got != "versioned" {
				t.Fatalf("versioned binding used a different capability: %s", got)
			}
			command := &gatewayv1.ConfiguredGrantCommand{CapabilityId: "runtime"}
			commandRequest := &gatewayv1.ReadConfiguredGrantContextRequest{Namespace: "red", Source: &gatewayv1.ConfiguredGrantSource{
				Selector: &gatewayv1.ConfiguredGrantSource_Command{Command: command},
			}}
			read(operatorCall, commandRequest, codes.InvalidArgument)
			command.PublicRevision = proto.String("")
			read(operatorCall, commandRequest, codes.InvalidArgument)
			for _, revision := range []string{"r1", "r2"} {
				command.PublicRevision = proto.String(revision)
				if reply := read(operatorCall, commandRequest, codes.OK); reply.GetPermission() != "command-"+revision || len(reply.GetPrincipals()) != 0 {
					t.Fatalf("wrong grant context for exact configured command %s: %v", revision, reply)
				}
			}
			request.Namespace = "blue"
			read(operatorCall, request, codes.NotFound)
			request.Namespace = "red"

			selected := grantFixtureRoute("/Agent", "agent", "1", "")
			primary := gatewayA.grant(t, ctx, operatorBearer, selected, http.StatusOK, "")
			if primary.Path != "/Agent" || primary.Permission != "agent-permission" || len(primary.Principals) != 1 || primary.Principals[0].SubjectID != member.SubjectID || primary.NextPageToken == "" {
				t.Fatalf("wrong A2A listener grant context: %+v", primary)
			}
			token := primary.NextPageToken
			selected.Set("pageToken", token)
			tail := gatewayA.grant(t, ctx, operatorBearer, selected, http.StatusOK, "")
			if len(tail.Principals) != 1 || tail.Principals[0].SubjectID != "a-worker" || tail.NextPageToken != "" {
				t.Fatalf("wrong A2A listener continuation: %+v", tail)
			}
			gatewayA.grant(t, ctx, memberBearer, selected, http.StatusForbidden, "denied")
			gatewayA.grant(t, ctx, memberBearer, grantFixtureRoute("/missing", "missing", "bad", "bad"), http.StatusForbidden, "denied")
			gatewayA.grant(t, ctx, operatorBearer, grantFixtureRoute("/Agent", "agent", "bad", ""), http.StatusBadRequest, "invalid")
			gatewayA.grant(t, ctx, operatorBearer, grantFixtureRoute("/missing", "agent", "", ""), http.StatusNotFound, "unmapped")
			otherScope := grantFixtureRoute("/Agent", "agent", "", "")
			otherScope.Set("namespace", "blue")
			gatewayA.grant(t, ctx, operatorBearer, otherScope, http.StatusNotFound, "unmapped")
			gatewayA.grant(t, ctx, operatorBearer, grantFixtureRoute("/Agent", "sibling", "", ""), http.StatusConflict, "sourceChanged")
			gatewayA.grant(t, ctx, operatorBearer, grantFixtureRoute("/unresolved", "missing", "", ""), http.StatusNotFound, "unresolved")
			lower := gatewayA.grant(t, ctx, operatorBearer, grantFixtureRoute("/agent", "sibling", "", ""), http.StatusOK, "")
			if lower.Permission != "case-sibling" || len(lower.Principals) != 0 {
				t.Fatalf("case-only A2A sibling was conflated: %+v", lower)
			}
			if mode == "split" {
				gatewayB := startConfiguredGrantGateway(t, ctx, operator, member, decision)
				seedConfiguredGrantGateway(t, operatorCall, gatewayB.rpc, provider.URL, "b", member.SubjectID)
				gatewayB.grant(t, ctx, operatorBearer, selected, http.StatusBadRequest, "invalid")
				independent := gatewayB.grant(t, ctx, operatorBearer, grantFixtureRoute("/Agent", "agent", "2", ""), http.StatusOK, "")
				if independent.Permission != "agent-permission" || len(independent.Principals) != 2 || independent.Principals[1].SubjectID != "b-worker" {
					t.Fatalf("the second listener did not read its own registry: %+v", independent)
				}
			}
			_, err = gatewayA.rpc.PutCapability(operatorCall, grantFixtureA2A("agent", "agent-changed"))
			mustWork(t, err)
			gatewayA.grant(t, ctx, operatorBearer, selected, http.StatusConflict, "pageChanged")
			_, err = authority.SetAssignment(ctx, adminBearer, "downgrade-operator", operator, "red", access.Member)
			mustWork(t, err)
			read(operatorCall, request, codes.PermissionDenied)
			gatewayA.grant(t, ctx, operatorBearer, selected, http.StatusForbidden, "denied")
			if stopAccess != nil {
				stopAccess()
				read(operatorCall, request, codes.Unavailable)
				gatewayA.grant(t, ctx, operatorBearer, selected, http.StatusServiceUnavailable, "")
			}
			if got := contacts.Load(); got != 0 {
				t.Fatalf("configured grant reads contacted the registered provider %d times", got)
			}
		})
	}
}

func configuredGrantTestAuthority(t *testing.T, ctx context.Context) (*access.Store, string, identity.Principal, identity.Principal, string, string) {
	t.Helper()
	store, err := accessstorage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "access.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	admin := identity.Principal{Kind: identity.User, SubjectID: "access-admin"}
	adminBearer := access.GenerateBearer()
	intent := access.BootstrapIntent{AuthorityID: store.AuthorityID(), RequestID: "bootstrap", Principal: admin, CredentialID: "admin"}
	_, err = store.Bootstrap(ctx, intent, access.BootstrapStageReceipt{Intent: intent, BearerDigest: sha256.Sum256([]byte(adminBearer))}, adminBearer)
	mustWork(t, err)
	for _, scope := range []string{"red", "blue"} {
		_, err = store.CreateNamespace(ctx, adminBearer, "create-"+scope, scope)
		mustWork(t, err)
	}
	issue := func(subject string, role access.Role) (identity.Principal, string) {
		p := identity.Principal{Kind: identity.User, SubjectID: subject}
		_, err := store.CreatePrincipal(ctx, adminBearer, "create-"+subject, p)
		mustWork(t, err)
		for _, scope := range []string{"red", "blue"} {
			_, err = store.SetAssignment(ctx, adminBearer, "assign-"+subject+"-"+scope, p, scope, role)
			mustWork(t, err)
		}
		issued, err := store.IssueCredential(ctx, adminBearer, "issue-"+subject, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: subject}, nil
		})
		mustWork(t, err)
		return p, issued.Bearer
	}
	op, opBearer := issue("operator", access.Operator)
	member, memberBearer := issue("member", access.Member)
	return store, adminBearer, op, member, opBearer, memberBearer
}

type configuredGrantTestGateway struct {
	rpc  gatewayv1.GatewayServiceClient
	web  string
	http *http.Client
}

func startConfiguredGrantGateway(t *testing.T, ctx context.Context, op, member identity.Principal, decision *gatewayAdmission) configuredGrantTestGateway {
	t.Helper()
	dir := t.TempDir()
	writeSplitTLSChain(t, dir, "grants")
	// The legacy fixture roles deliberately disagree with Access.
	legacyOperator := identity.Actor{Namespace: "red", Principal: member}
	legacyMember := identity.Actor{Namespace: "red", Principal: op}
	settings := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), TLS: tlsFiles{
		Cert: filepath.Join(dir, "grants-leaf.pem"), Key: filepath.Join(dir, "grants-key.pem"),
	}, Gateway: &gatewaySettings{
		HTTPListen: "127.0.0.1:0",
		A2A: map[string]a2aRoute{
			"/Agent":      {Namespace: "red", CapabilityID: "agent"},
			"/agent":      {Namespace: "red", CapabilityID: "sibling"},
			"/unresolved": {Namespace: "red", CapabilityID: "missing"},
		},
		A2AOperator: &a2aOperatorSettings{IndexPath: "/ops/a2a"},
	}}, []fixtureCredential{{Token: strings.Repeat("l", 32), Principal: legacyOperator}, {Token: strings.Repeat("m", 32), Principal: legacyMember}}, legacyOperator)
	fixtureMember(&settings, legacyMember)
	cfg := Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, settings)}
	resolved, err := resolveSettings(cfg)
	mustWork(t, err)
	resolved.gatewayAdmission = decision
	options, err := resolvedOptions(cfg, resolved, nil)
	mustWork(t, err)
	var rpcTransport *transport
	var web *gatewayHTTP
	app := fx.New(options, fx.Populate(&rpcTransport, &web), fx.NopLogger)
	mustWork(t, app.Start(ctx))
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		mustWork(t, app.Stop(stop))
	})
	roots := x509.NewCertPool()
	pem, err := os.ReadFile(filepath.Join(dir, "grants-ca.pem"))
	mustWork(t, err)
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("missing fixture Gateway CA")
	}
	tlsConfig := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	conn, err := grpc.NewClient("passthrough:///"+rpcTransport.listener.Addr().String(), grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, conn.Close()) })
	httpTransport := &http.Transport{TLSClientConfig: tlsConfig.Clone()}
	t.Cleanup(httpTransport.CloseIdleConnections)
	return configuredGrantTestGateway{gatewayv1.NewGatewayServiceClient(conn), "https://" + web.address.String() + "/ops/a2a", &http.Client{Transport: httpTransport, Timeout: 4 * time.Second}}
}

func grantFixtureRoute(path, capability, size, token string) url.Values {
	query := url.Values{"namespace": {"red"}, "mode": {"configured-grants"}, "path": {path}, "capability": {capability}}
	if size != "" {
		query.Set("pageSize", size)
	}
	if token != "" {
		query.Set("pageToken", token)
	}
	return query
}

type a2aConfiguredGrantPage struct {
	Path, Permission, NextPageToken string
	Principals                      []struct{ SubjectID string }
}

func (g configuredGrantTestGateway) grant(t *testing.T, ctx context.Context, bearer string, query url.Values, want int, reason string) a2aConfiguredGrantPage {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.web+"?"+query.Encode(), nil)
	mustWork(t, err)
	req.Header.Set("Authorization", "Bearer "+bearer)
	res, err := g.http.Do(req)
	mustWork(t, err)
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	mustWork(t, err)
	if res.StatusCode != want || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("configured grants HTTP: got %d %s: %s; want %d", res.StatusCode, res.Header.Get("Cache-Control"), body, want)
	}
	var result a2aConfiguredGrantPage
	if want == http.StatusOK {
		mustWork(t, json.Unmarshal(body, &result))
		for _, private := range []string{`"endpoint"`, `"tag"`, `"eligible"`, bearer, "https://"} {
			if strings.Contains(string(body), private) {
				t.Fatal("unexpected private route or credential metadata")
			}
		}
	} else {
		text := string(body)
		if (reason != "" && text != `{"reason":"`+reason+`"}`+"\n") ||
			strings.Contains(text, `"principals"`) || strings.Contains(text, `"nextPageToken"`) {
			t.Fatalf("unexpected HTTP error response: %s", body)
		}
	}
	return result
}

func seedConfiguredGrantGateway(t *testing.T, ctx context.Context, client gatewayv1.GatewayServiceClient, endpoint, prefix, member string) {
	t.Helper()
	for id, protocol := range map[string]gatewayv1.Protocol{"mcp": gatewayv1.Protocol_PROTOCOL_MCP, "a2a": gatewayv1.Protocol_PROTOCOL_A2A} {
		_, err := client.PutUpstream(ctx, &gatewayv1.PutUpstreamRequest{Namespace: "red", Upstream: &gatewayv1.Upstream{Id: id, Endpoint: endpoint, Protocol: protocol}})
		mustWork(t, err)
	}
	for _, capability := range []*gatewayv1.PutCapabilityRequest{
		grantFixtureMCP("", "legacy-"+prefix), grantFixtureMCP("r1", "versioned"),
		grantFixtureA2A("agent", "agent-permission"), grantFixtureA2A("sibling", "case-sibling"),
	} {
		_, err := client.PutCapability(ctx, capability)
		mustWork(t, err)
	}
	for _, revision := range []string{"r1", "r2"} {
		_, err := client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Namespace: "red", Capability: &gatewayv1.Capability{
			Id: "runtime", Revision: revision, Permission: "command-" + revision,
			Command: &gatewayv1.CommandTarget{Id: "provider", Revision: "frozen"}, InputSchemaJson: []byte(grantFixtureSchema), OutputSchemaJson: []byte(grantFixtureSchema),
		}})
		mustWork(t, err)
	}
	_, err := client.PutVirtualServer(ctx, &gatewayv1.PutVirtualServerRequest{Namespace: "red", VirtualServer: &gatewayv1.VirtualServer{
		Id: "publication", Tools: []*gatewayv1.ToolBinding{{Alias: "alias", CapabilityId: "tool"}, {Alias: "versioned", CapabilityId: "tool", Revision: "r1"}},
	}})
	mustWork(t, err)
	for _, permission := range []string{"legacy-" + prefix, "agent-permission"} {
		for kind, subject := range map[string]string{"user": member, "workload": prefix + "-worker"} {
			_, err := client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Namespace: "red", Allowed: true, Grant: &gatewayv1.Grant{PrincipalKind: kind, SubjectId: subject, Permission: permission}})
			mustWork(t, err)
		}
	}
}

const grantFixtureSchema = `{"type":"object"}`

func grantFixtureMCP(revision, permission string) *gatewayv1.PutCapabilityRequest {
	item := &gatewayv1.Capability{Id: "tool", Revision: revision, Permission: permission, UpstreamId: "mcp", UpstreamTool: "echo", Protocol: gatewayv1.Protocol_PROTOCOL_MCP}
	if revision != "" {
		item.InputSchemaJson, item.OutputSchemaJson = []byte(grantFixtureSchema), []byte(grantFixtureSchema)
	}
	return &gatewayv1.PutCapabilityRequest{Namespace: "red", Capability: item}
}

func grantFixtureA2A(id, permission string) *gatewayv1.PutCapabilityRequest {
	return &gatewayv1.PutCapabilityRequest{Namespace: "red", Capability: &gatewayv1.Capability{Id: id, Permission: permission, UpstreamId: "a2a", Protocol: gatewayv1.Protocol_PROTOCOL_A2A}}
}
