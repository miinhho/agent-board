//go:build ignore

// The fixture runner copies this source to a standalone Go module.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strconv"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	agentboard "github.com/miinhho/agent-board/sdk/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if os.Getenv("AGENT_BOARD_ASSIGNMENT_VERIFY") == "1" {
		verifyWorkloadAssignment(ctx)
		return
	}
	if os.Getenv("AGENT_BOARD_POLICY_VERIFY") == "1" {
		verifyWorkspaceCreatePolicy(ctx)
		return
	}
	endpoint := agentboard.Endpoint{
		Target: os.Getenv("AGENT_BOARD_SDK_ENDPOINT"), Token: os.Getenv("AGENT_BOARD_SDK_TOKEN"),
		TLS: agentboard.TLS{RootCAPEM: must(os.ReadFile(os.Getenv("AGENT_BOARD_SDK_CA")))},
	}
	workload := os.Getenv("AGENT_BOARD_SDK_WORKLOAD_TOKEN")
	executionTarget := os.Getenv("AGENT_BOARD_SDK_EXECUTION_ENDPOINT")
	require(executionTarget == "" || executionTarget != endpoint.Target, "split Execution must use a separate endpoint")
	executionRole := agentboard.EndpointOverride{Target: executionTarget}
	app := must(agentboard.New(agentboard.Config{Namespace: "sdk-smoke", Endpoint: endpoint, Execution: executionRole}))
	defer app.Close()
	gateway(ctx, app.Gateway, endpoint)

	inbox(ctx, endpoint, os.Getenv("AGENT_BOARD_SDK_INBOX_ENDPOINT"), workload)

	space := workspace(ctx, app.Workspaces)
	execution(ctx, app.Execution, space.ID)
	worker(ctx, app, endpoint, executionRole, workload, space.ID)
	check(app.Workspaces.Delete(ctx, space.ID))
	_, err := app.Workspaces.Get(ctx, space.ID)
	require(status.Code(err) == codes.NotFound, "Workspace deleted resource status: %v", err)
	recorded := must(app.Workspaces.Inspect(ctx, space.ID, agentboard.WorkspaceInspectOptions{}))
	require(recorded.Workspace.ID == space.ID && recorded.Workspace.DeletionRecorded &&
		recorded.Workspace.RecordedExpiresAt.Equal(space.ExpiresAt) &&
		recorded.ProviderObservation.Status == agentboard.WorkspaceProviderNotQueried &&
		recorded.ProviderObservation.CheckedAt.IsZero(), "DB-only inspection after deletion: %+v", recorded)
	observed := must(app.Workspaces.Inspect(ctx, space.ID, agentboard.WorkspaceInspectOptions{ObserveProvider: true}))
	require(observed.Workspace == recorded.Workspace &&
		observed.ProviderObservation.Status == agentboard.WorkspaceProviderAbsent &&
		!observed.ProviderObservation.CheckedAt.IsZero(), "provider observation after deletion: %+v", observed)
	remaining := must(app.Workspaces.List(ctx, agentboard.WorkspaceListOptions{}))
	require(len(remaining.Workspaces) == 1 && remaining.Workspaces[0].ID == os.Getenv("AGENT_BOARD_SDK_WORKSPACE") &&
		remaining.NextAfterWorkspaceID == "", "Workspace list after deletion: %+v", remaining)
}

func verifyWorkloadAssignment(ctx context.Context) {
	const namespace, owner, workload = "sdk-assignment", "owner", "workload"
	target, token := os.Getenv("AGENT_BOARD_ASSIGNMENT_ENDPOINT"), os.Getenv("AGENT_BOARD_ASSIGNMENT_TOKEN")
	require(target != "" && target != "127.0.0.1:1" && token != "" && token != "wrong-default", "Assignment fixture requires an explicit Execution endpoint and operator token")
	app := must(agentboard.New(agentboard.Config{
		Namespace: namespace,
		Endpoint:  agentboard.Endpoint{Target: "127.0.0.1:1", Token: "wrong-default", TLS: agentboard.TLS{Insecure: true}},
		Execution: agentboard.EndpointOverride{Target: target, Token: token},
	}))
	defer app.Close()

	assertAssignment := func(assignment *agentboard.WorkloadAssignment, workloadID string, revision int64) {
		require(assignment.GetNamespace() == namespace && assignment.GetOwnerId() == owner &&
			assignment.GetWorkloadId() == workloadID && assignment.GetRevision() == revision,
			"Assignment for %s/%s, workload %q at revision %d: %v", namespace, owner, workloadID, revision, assignment)
	}
	assertAssignment(must(app.Execution.GetWorkloadAssignment(ctx, owner)), "", 0)
	set := must(app.Execution.SetWorkloadAssignment(ctx, owner, workload, "set-initial", 0))
	require(set.GetAction() == executionv1.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_SET &&
		set.GetRequestId() == "set-initial" && set.GetExpectedRevision() == 0, "Assignment SET receipt: %v", set)
	assertAssignment(set.GetAssignment(), workload, 1)
	clear := must(app.Execution.ClearWorkloadAssignment(ctx, owner, "clear-workload", 1))
	require(clear.GetAction() == executionv1.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_CLEAR &&
		clear.GetRequestId() == "clear-workload" && clear.GetExpectedRevision() == 1, "Assignment CLEAR receipt: %v", clear)
	assertAssignment(clear.GetAssignment(), "", 2)
	_, err := app.Execution.ClearWorkloadAssignment(ctx, owner, "stale-clear", 1)
	require(status.Code(err) == codes.Aborted, "Assignment stale revision: %v", err)
	log.Print("Installed Go SDK: Execution workload assignment routing, receipts, and stale revision verified")
}

func verifyWorkspaceCreatePolicy(ctx context.Context) {
	namespace := os.Getenv("AGENT_BOARD_POLICY_NAMESPACE")
	client := func(ns, tokenKey string) *agentboard.AgentBoard {
		return must(agentboard.New(agentboard.Config{Namespace: ns, Endpoint: agentboard.Endpoint{
			Target: os.Getenv("AGENT_BOARD_POLICY_ADDRESS"), Token: os.Getenv(tokenKey),
			TLS: agentboard.TLS{RootCAPEM: []byte(os.Getenv("AGENT_BOARD_POLICY_CA"))},
		}}))
	}
	operator := client(namespace, "AGENT_BOARD_POLICY_OPERATOR")
	defer operator.Close()
	guest := client(namespace, "AGENT_BOARD_POLICY_GUEST")
	defer guest.Close()
	other := client("east", "AGENT_BOARD_POLICY_OPERATOR")
	defer other.Close()
	initial := agentboard.WorkspaceCreatePolicySpec{
		DefaultImage: "policy:old", AllowedImages: []string{"policy:old"}, DefaultTTL: time.Minute, MaxTTL: time.Minute,
	}
	updated := agentboard.WorkspaceCreatePolicySpec{
		DefaultImage: "policy:new", AllowedImages: []string{"policy:new"}, DefaultTTL: 2 * time.Minute, MaxTTL: 2 * time.Minute,
	}
	w := operator.Workspaces
	require(must(w.GetCreatePolicy(ctx)) == nil, "expected no initial Workspace creation policy")
	_, err := guest.Workspaces.SetCreatePolicy(ctx, "denied", 0, updated)
	require(status.Code(err) == codes.PermissionDenied, "guest policy mutation status: %v", err)
	_, err = other.Workspaces.SetCreatePolicy(ctx, "wrong-namespace", 0, updated)
	require(status.Code(err) == codes.PermissionDenied, "cross-namespace policy mutation status: %v", err)
	require(must(w.GetCreatePolicy(ctx)) == nil, "guest mutation changed the policy")

	first := must(w.SetCreatePolicy(ctx, "initialize", 0, initial))
	require(first.Namespace == namespace && first.RequestID == "initialize" && first.ExpectedRevision == 0 &&
		first.Policy.Revision == 1 && reflect.DeepEqual(first.Policy.Spec, initial), "wrong initial policy receipt: %+v", first)
	second := must(w.SetCreatePolicy(ctx, "update", first.Policy.Revision, updated))
	require(second.Policy.Revision == 2 && reflect.DeepEqual(second.Policy.Spec, updated), "wrong updated policy: %+v", second)
	require(reflect.DeepEqual(must(w.SetCreatePolicy(ctx, "initialize", 0, initial)), first), "policy replay returned the latest state instead of the original receipt")
	require(reflect.DeepEqual(must(w.GetCreatePolicy(ctx)), &second.Policy), "policy replay changed the current revision")
	log.Print("Installed Go SDK: Workspace policy authorization, no-write, and exact replay verified")
}

func gateway(ctx context.Context, gateway *agentboard.Gateway, endpoint agentboard.Endpoint) {
	unknown := endpoint
	unknown.Token = "not-a-fixture-token"
	// Each role can be configured by itself without even choosing a default address.
	unauthorized := must(agentboard.New(agentboard.Config{Namespace: "sdk-smoke", Gateway: agentboard.EndpointOverride{
		Target: unknown.Target, Token: unknown.Token, TLS: &unknown.TLS,
	}}))
	defer unauthorized.Close()
	_, err := unauthorized.Gateway.Admin.Upstreams.List(ctx)
	require(status.Code(err) == codes.Unauthenticated, "Gateway unauthenticated status: %v", err)
	untrusted := endpoint
	untrusted.RootCAPEM = nil
	noTrust := must(agentboard.New(agentboard.Config{Namespace: "sdk-smoke", Endpoint: untrusted}))
	defer noTrust.Close()
	_, err = noTrust.Gateway.Admin.Upstreams.List(ctx)
	require(status.Code(err) == codes.Unavailable, "Gateway accepted an untrusted server: %v", err)

	input := agentboard.JSON{"text": "go"}
	reply := must(gateway.Capabilities.Invoke(ctx, "echo", "r1", input))
	require(!reply.Failed && reflect.DeepEqual(reply.Output, input), "wrong direct invocation: %+v", reply)
	failure := must(gateway.Capabilities.Invoke(ctx, "fail", "r1", input))
	require(failure.Failed && failure.Output != nil, "tool failure lost: %+v", failure)
	direct, err := gateway.Capabilities.Invoke(ctx, "does-not-exist", "r1", input)
	require(direct == nil && status.Code(err) == codes.NotFound, "direct RPC failure was not NotFound: %v, %v", direct, err)

	aliases := must(gateway.Tools.List(ctx, "sdk-tools"))
	require(slices.Contains(aliases, agentboard.ToolBinding{Alias: "echo", CapabilityID: "echo", Revision: "r1"}) &&
		slices.Contains(aliases, agentboard.ToolBinding{Alias: "fail", CapabilityID: "fail", Revision: "r1"}), "alias discovery did not return fixture bindings: %v", aliases)
	alias := must(gateway.Tools.Call(ctx, "sdk-tools", "echo", input))
	require(!alias.IsError && len(alias.Content) != 0 && reflect.DeepEqual(alias.StructuredContent, input), "wrong alias invocation: %+v", alias)
	alias = must(gateway.Tools.Call(ctx, "sdk-tools", "fail", input))
	require(alias.IsError && len(alias.Content) != 0, "alias tool failure lost: %+v", alias)
	alias, err = gateway.Tools.Call(ctx, "sdk-tools", "does-not-exist", input)
	require(alias == nil && status.Code(err) == codes.NotFound, "alias RPC failure was not NotFound: %v, %v", alias, err)
	require(slices.Contains(must(gateway.Admin.VirtualServers.List(ctx)), "sdk-tools"), "Gateway omitted the discoverable virtual server")
	require(slices.ContainsFunc(must(gateway.Admin.Capabilities.List(ctx)), func(c agentboard.Capability) bool {
		return c.ID == "echo" && c.Revision == "r1" && c.InputSchema["type"] == "object"
	}), "Gateway omitted an authorized capability or its schema")
	firstUse := must(gateway.Admin.Upstreams.ListUses(ctx, "sdk-upstream", "", 1))
	require(slices.Equal(firstUse.Uses, []agentboard.ManagedMcpUpstreamUse{
		{CapabilityID: "echo", Revision: "r1", UpstreamTool: "echo", PublicationID: "sdk-tools", Alias: "echo"},
	}) && firstUse.NextPageToken != "" && !firstUse.Unused, "first configured upstream use: %+v", firstUse)
	nextUse := must(gateway.Admin.Upstreams.ListUses(ctx, "sdk-upstream", firstUse.NextPageToken, 1))
	require(slices.Equal(nextUse.Uses, []agentboard.ManagedMcpUpstreamUse{
		{CapabilityID: "fail", Revision: "r1", UpstreamTool: "fail", PublicationID: "sdk-tools", Alias: "fail"},
	}) && nextUse.NextPageToken == "" && !nextUse.Unused, "next configured upstream use: %+v", nextUse)
	const grantFixture = "go-grant-saved"
	check(gateway.Admin.Capabilities.Put(ctx, agentboard.Capability{
		ID: grantFixture, Permission: grantFixture, Protocol: agentboard.ProtocolMCP, UpstreamID: "sdk-upstream", UpstreamTool: "echo",
	}))
	saved := agentboard.ToolBinding{Alias: "saved", CapabilityID: grantFixture}
	check(gateway.Admin.VirtualServers.Create(ctx, agentboard.VirtualServer{ID: grantFixture, Tools: []agentboard.ToolBinding{saved}}))
	check(gateway.Admin.Grants.Allow(ctx, agentboard.Grant{PrincipalKind: "workload", SubjectID: "go-grantee", Permission: grantFixture}))
	configured := must(gateway.Admin.Grants.ForSavedBinding(ctx, grantFixture, saved, "", 1))
	require(configured.Permission == grantFixture && configured.NextPageToken == "" && slices.Equal(configured.Principals,
		[]agentboard.ConfiguredGrantPrincipal{{PrincipalKind: "workload", SubjectID: "go-grantee"}}), "wrong saved unversioned grant context: %+v", configured)
	upstream := agentboard.Upstream{ID: "go-consumer", Endpoint: "https://example.invalid/mcp", Protocol: agentboard.ProtocolMCP}
	check(gateway.Admin.Upstreams.Put(ctx, upstream))
	require(slices.Contains(must(gateway.Admin.Upstreams.List(ctx)), upstream), "Gateway did not persist upstream")
	receipt := must(gateway.Admin.Upstreams.RegisterA2ACard(ctx, "sdk-a2a-card"))
	wantCard := agentboard.Upstream{ID: "sdk-a2a-card", Endpoint: os.Getenv("AGENT_BOARD_VERIFY_CARD_ENDPOINT"), Protocol: agentboard.ProtocolA2A}
	require(receipt.Upstream == wantCard && receipt.Streaming && !receipt.Push, "A2A card registration receipt: %+v", receipt)
	require(slices.Contains(must(gateway.Admin.Upstreams.List(ctx)), wantCard), "Gateway did not persist the card upstream")

	const name = "go-registered"
	toolSchema := agentboard.JSON{"type": "object"}
	check(gateway.Admin.Capabilities.Put(ctx, agentboard.Capability{
		ID: name, Revision: "r1", UpstreamID: "sdk-upstream", UpstreamTool: "echo", Protocol: agentboard.ProtocolMCP,
		Permission: name, Description: "Go registered echo", InputSchema: toolSchema, OutputSchema: toolSchema,
	}))
	servers := gateway.Admin.VirtualServers
	original := agentboard.VirtualServer{ID: name, Tools: []agentboard.ToolBinding{
		{Alias: "echo", CapabilityID: name, Revision: "r1"},
	}}
	winner := agentboard.VirtualServer{ID: name, Tools: []agentboard.ToolBinding{
		{Alias: "winner", CapabilityID: name, Revision: "r1"},
	}}
	check(servers.Create(ctx, original))
	require(slices.Contains(must(servers.ListManaged(ctx)), name), "operator inventory omitted the ungranted publication")
	before := must(servers.GetManaged(ctx, name))
	require(before.ContentTag != "" && reflect.DeepEqual(before.VirtualServer, original), "incorrect complete publication: %+v", before)
	require(status.Code(servers.Create(ctx, winner)) == codes.AlreadyExists, "duplicate create did not return AlreadyExists")
	check(servers.Replace(ctx, winner, before.ContentTag))
	require(status.Code(servers.Replace(ctx, original, before.ContentTag)) == codes.Aborted, "stale replacement did not return Aborted")
	after := must(servers.GetManaged(ctx, name))
	require(after.ContentTag != "" && after.ContentTag != before.ContentTag && reflect.DeepEqual(after.VirtualServer, winner), "stale replacement clobbered the winner: %+v", after)
	grant := agentboard.Grant{PrincipalKind: "user", SubjectID: "sdk-consumer", Permission: name}
	require(!slices.Contains(must(gateway.Admin.VirtualServers.List(ctx)), name), "ungranted virtual server was visible")
	check(gateway.Admin.Grants.Allow(ctx, grant))
	require(slices.Contains(must(gateway.Admin.Grants.List(ctx)), grant), "operator inventory omitted the new grant")
	require(slices.Contains(must(gateway.Admin.VirtualServers.List(ctx)), name), "grant did not expose the virtual server")
	alias = must(gateway.Tools.Call(ctx, name, "winner", input))
	require(!alias.IsError && reflect.DeepEqual(alias.StructuredContent, input), "registered binding did not invoke: %+v", alias)
	check(gateway.Admin.Grants.Revoke(ctx, grant))
	require(!slices.Contains(must(gateway.Admin.Grants.List(ctx)), grant), "operator inventory retained the revoked grant")
	require(!slices.Contains(must(gateway.Admin.VirtualServers.List(ctx)), name), "revoked virtual server remained visible")
	log.Println("Gateway: native discovery and invocation results, registry update and TLS/authentication failures")
}

func inbox(ctx context.Context, endpoint agentboard.Endpoint, inboxTarget, workload string) {
	const topic, sub, message = "go-topic", "go-subscription", "go-message"
	require(inboxTarget != "" && inboxTarget != endpoint.Target, "verification requires a separate Inbox-only endpoint")
	// The reader overrides the default address and identity; the publisher
	// configures only Inbox, without a common endpoint to fall back to.
	reader := must(agentboard.New(agentboard.Config{Namespace: "sdk-smoke", Endpoint: endpoint, Inbox: agentboard.EndpointOverride{Target: inboxTarget, Token: workload}}))
	defer reader.Close()
	publisher := must(agentboard.New(agentboard.Config{Namespace: "sdk-smoke", Inbox: agentboard.EndpointOverride{Target: inboxTarget, Token: endpoint.Token, TLS: &endpoint.TLS}}))
	defer publisher.Close()
	_, selectorErr := publisher.Inbox.ListSubscriptionWorkloads(ctx, "", 1)
	require(status.Code(selectorErr) == codes.Unimplemented, "legacy Inbox exposed workload selection: %v", selectorErr)
	const previewLimit = 16 << 10
	payload := bytes.Repeat([]byte{0x00, 0xfe, 0x80, 0x41}, previewLimit/4+1)
	payload[previewLimit] = 0x42
	registered := must(publisher.Inbox.RegisterSubscriptionWithReceipt(ctx, topic, sub, "sdk-worker"))
	require(registered == (agentboard.SubscriptionReceipt{SubscriptionID: sub}),
		"Inbox returned the wrong registration receipt: %+v", registered)
	check(reader.Inbox.Subscribe(ctx, topic+"-legacy", sub+"-legacy"))
	subscriptions := must(publisher.Inbox.ListSubscriptions(ctx, "", 1))
	require(len(subscriptions.Subscriptions) == 1 && subscriptions.Subscriptions[0] == (agentboard.SubscriptionSummary{
		SubscriptionID: sub, Topic: topic, WorkloadID: "sdk-worker",
	}) && subscriptions.NextAfterSubscriptionID == sub, "Inbox returned the wrong subscription page: %+v", subscriptions)
	tail := must(publisher.Inbox.ListSubscriptions(ctx, subscriptions.NextAfterSubscriptionID, 1))
	require(len(tail.Subscriptions) == 1 && tail.Subscriptions[0].SubscriptionID == sub+"-legacy" &&
		tail.NextAfterSubscriptionID == "", "Inbox returned the wrong next subscription page: %+v", tail)
	search := must(publisher.Inbox.SearchSubscriptions(ctx, agentboard.SearchSubscriptionsOptions{
		SubscriptionID: sub + "-legacy", Topic: topic + "-legacy", PageSize: 1,
	}))
	require(slices.Equal(search.Subscriptions, tail.Subscriptions) && search.NextAfterSubscriptionID == "",
		"Inbox search missed the off-page subscription: %+v", search)
	search = must(publisher.Inbox.SearchSubscriptions(ctx, agentboard.SearchSubscriptionsOptions{
		SubscriptionID: sub + "-legacy", Topic: topic, PageSize: 1,
	}))
	require(len(search.Subscriptions) == 0 && search.NextAfterSubscriptionID == "", "Inbox ignored a subscription filter: %+v", search)
	receipt := must(publisher.Inbox.PublishWithReceipt(ctx, topic, message, payload))
	require(receipt == (agentboard.PublicationReceipt{MessageID: message}), "Inbox returned the wrong publication receipt: %+v", receipt)
	page := must(publisher.Inbox.ListDeliveries(ctx, sub, "", 1))
	require(len(page.Deliveries) == 1 && page.NextAfterDeliveryID == "", "Inbox returned the wrong pending page: %+v", page)
	pending := page.Deliveries[0]
	require(pending.DeliveryID != "" && pending.MessageID == message && pending.PublisherSubjectID == "sdk-consumer" &&
		pending.PublisherKind == "user" && pending.State == "pending" && !pending.MessageIDOmitted &&
		!pending.PublisherSubjectIDOmitted, "Inbox returned the wrong delivery summary: %+v", pending)
	fanout := must(publisher.Inbox.ListPublicationDeliveries(ctx, receipt.MessageID, "", 1))
	require(len(fanout.Deliveries) == 1 && fanout.Deliveries[0] == (agentboard.PublicationDeliverySummary{
		DeliveryID: pending.DeliveryID, SubscriptionID: sub, State: "pending",
	}) && fanout.NextAfterDeliveryID == "", "Inbox returned the wrong publication fanout: %+v", fanout)
	found := must(publisher.Inbox.SearchDeliveries(ctx, sub, agentboard.SearchDeliveriesOptions{
		MessageID: message, State: agentboard.DeliveryPending, PageSize: 1,
	}))
	require(slices.Equal(found.Deliveries, page.Deliveries) && found.NextAfterDeliveryID == "", "Inbox search missed a pending delivery: %+v", found)
	detail := must(publisher.Inbox.GetDelivery(ctx, sub, pending.DeliveryID))
	require(detail.Delivery == pending && bytes.Equal(detail.PayloadPreview, payload[:previewLimit]) &&
		detail.PayloadTruncated && detail.RejectionReason == "" && !detail.RejectionReasonOmitted,
		"Inbox returned the wrong pending detail: %+v (preview: %d bytes, truncated: %t)", detail.Delivery, len(detail.PayloadPreview), detail.PayloadTruncated)
	_, claimErr := publisher.Inbox.Claim(ctx, sub)
	require(status.Code(claimErr) == codes.PermissionDenied, "Inbox publisher claim on pending delivery: want PermissionDenied, got %v", claimErr)
	delivery := must(reader.Inbox.Claim(ctx, sub))
	require(delivery != nil && delivery.MessageID == message && bytes.Equal(delivery.Payload, payload) &&
		delivery.Namespace() == "sdk-smoke" && delivery.PublisherSubjectID == "sdk-consumer" &&
		delivery.PublisherKind == "user" && delivery.SubscriptionID == sub && delivery.ID == pending.DeliveryID && !delivery.ExpiresAt.IsZero(),
		"Inbox returned incorrect claimed delivery: %+v", delivery)
	check(delivery.Ack(ctx))
	err := delivery.Ack(ctx)
	require(status.Code(err) == codes.FailedPrecondition, "Inbox acknowledged an already settled lease: %v", err)
	check(publisher.Inbox.Publish(ctx, topic, message+"-reject", payload))
	delivery = must(reader.Inbox.Claim(ctx, sub))
	require(delivery != nil && delivery.MessageID == message+"-reject", "Inbox returned wrong second delivery")
	check(delivery.Reject(ctx, "not accepted"))
	rejected := must(publisher.Inbox.GetDelivery(ctx, sub, delivery.ID))
	found = must(publisher.Inbox.SearchDeliveries(ctx, sub, agentboard.SearchDeliveriesOptions{
		State: agentboard.DeliveryRejected, PageSize: 1,
	}))
	require(slices.Equal(found.Deliveries, []agentboard.DeliverySummary{rejected.Delivery}) && found.NextAfterDeliveryID == "",
		"Inbox search missed the rejected outcome: %+v", found)
	found = must(publisher.Inbox.SearchDeliveries(ctx, sub, agentboard.SearchDeliveriesOptions{
		MessageID: message, State: agentboard.DeliveryRejected, PageSize: 1,
	}))
	require(len(found.Deliveries) == 0 && found.NextAfterDeliveryID == "", "Inbox ignored a delivery filter: %+v", found)
	require(rejected.Delivery.State == "rejected" && rejected.RejectionReason == "not accepted" &&
		!rejected.RejectionReasonOmitted, "Inbox returned the wrong rejected detail: %+v", rejected.Delivery)
	page = must(publisher.Inbox.ListDeliveries(ctx, sub, "", 1))
	require(len(page.Deliveries) == 1 && page.NextAfterDeliveryID == page.Deliveries[0].DeliveryID &&
		page.NextAfterDeliveryID != "", "Inbox returned an invalid delivery cursor: %+v", page)
	next := must(publisher.Inbox.ListDeliveries(ctx, sub, page.NextAfterDeliveryID, 1))
	require(len(next.Deliveries) == 1 && next.NextAfterDeliveryID == "" &&
		next.Deliveries[0].DeliveryID != page.NextAfterDeliveryID &&
		slices.Contains([]string{page.Deliveries[0].State, next.Deliveries[0].State}, "acked") &&
		slices.Contains([]string{page.Deliveries[0].State, next.Deliveries[0].State}, "rejected"),
		"Inbox returned the wrong settled pages: %+v, %+v", page, next)
	err = delivery.Reject(ctx, "stale")
	require(status.Code(err) == codes.FailedPrecondition, "Inbox rejected an already settled lease: %v", err)
	require(must(reader.Inbox.Claim(ctx, sub)) == nil, "Inbox redelivered a settled message")
	combined := must(agentboard.New(agentboard.Config{Namespace: "sdk-smoke", Endpoint: endpoint, Inbox: agentboard.EndpointOverride{Token: workload}}))
	defer combined.Close()
	_, err = combined.Inbox.Claim(ctx, sub)
	require(status.Code(err) == codes.NotFound, "Inbox split override leaked the subscription to the default address: %v", err)
	// Rebind the same credentials and endpoints in another namespace. The same
	// subscription/message names accept different content and settle independently.
	otherReader := must(agentboard.New(agentboard.Config{Namespace: "sdk-other", Inbox: agentboard.EndpointOverride{Target: inboxTarget, Token: workload, TLS: &endpoint.TLS}}))
	defer otherReader.Close()
	otherPublisher := must(agentboard.New(agentboard.Config{Namespace: "sdk-other", Inbox: agentboard.EndpointOverride{Target: inboxTarget, Token: endpoint.Token, TLS: &endpoint.TLS}}))
	defer otherPublisher.Close()
	_, err = otherPublisher.Inbox.SearchSubscriptions(ctx, agentboard.SearchSubscriptionsOptions{SubscriptionID: sub})
	require(status.Code(err) == codes.PermissionDenied, "Inbox search leaked into a member-only namespace: %v", err)
	_, err = otherPublisher.Inbox.ListSubscriptions(ctx, "", 1)
	require(status.Code(err) == codes.PermissionDenied, "Inbox operator leaked into a member-only namespace: %v", err)
	check(otherReader.Inbox.Subscribe(ctx, topic, sub))
	otherPayload := []byte("different content")
	check(otherPublisher.Inbox.Publish(ctx, topic, message, otherPayload))
	require(must(reader.Inbox.Claim(ctx, sub)) == nil, "other namespace publication entered origin subscription")
	otherDelivery := must(otherReader.Inbox.Claim(ctx, sub))
	require(otherDelivery != nil && otherDelivery.Namespace() == "sdk-other" && bytes.Equal(otherDelivery.Payload, otherPayload), "other namespace returned wrong delivery: %+v", otherDelivery)
	check(otherDelivery.Ack(ctx))
	log.Println("Inbox: operator registration, publisher claim denial, paged inspection, binary preview, and exact lease settlement")
}

func workspace(ctx context.Context, workspaces *agentboard.Workspaces) *agentboard.Workspace {
	space := must(workspaces.Create(ctx, "go-workspace", agentboard.WorkspaceOptions{}))
	got := must(workspaces.Get(ctx, space.ID))
	seconds := must(strconv.ParseInt(os.Getenv("AGENT_BOARD_SDK_EXPIRY_SECONDS"), 10, 64))
	nanos := must(strconv.ParseInt(os.Getenv("AGENT_BOARD_SDK_EXPIRY_NANOS"), 10, 32))
	require(space.ID != "" && *space == *got && space.Image == "sdk:fixture" && space.State == "Running" &&
		space.ExpiresAt.Equal(time.Unix(seconds, nanos)), "Workspace returned incorrect image, state, or timestamp: create=%+v get=%+v", space, got)
	inspected := must(workspaces.Inspect(ctx, space.ID, agentboard.WorkspaceInspectOptions{ObserveProvider: true}))
	observation := inspected.ProviderObservation
	require(inspected.Workspace.ID == space.ID && inspected.Workspace.Image == space.Image &&
		!inspected.Workspace.DeletionRecorded && inspected.Workspace.RecordedExpiresAt.Equal(space.ExpiresAt) &&
		!inspected.BindingReadAt.IsZero() && !observation.CheckedAt.Before(inspected.BindingReadAt) &&
		observation.Status == agentboard.WorkspaceProviderPresent && observation.ProviderState == space.State &&
		observation.ProviderExpiresAt.Equal(space.ExpiresAt), "Workspace inspection: %+v", inspected)
	page := must(workspaces.List(ctx, agentboard.WorkspaceListOptions{PageSize: 1}))
	require(len(page.Workspaces) == 1 && page.NextAfterWorkspaceID == page.Workspaces[0].ID,
		"Workspace first page: %+v", page)
	last := must(workspaces.List(ctx, agentboard.WorkspaceListOptions{AfterWorkspaceID: page.NextAfterWorkspaceID, PageSize: 1}))
	require(len(last.Workspaces) == 1 && last.NextAfterWorkspaceID == "", "Workspace last page: %+v", last)
	ids := []string{space.ID, os.Getenv("AGENT_BOARD_SDK_WORKSPACE")}
	slices.Sort(ids)
	require(slices.Equal([]string{page.Workspaces[0].ID, last.Workspaces[0].ID}, ids),
		"Workspace pages returned incorrect bindings: %+v, %+v", page, last)
	for _, summary := range []agentboard.WorkspaceSummary{page.Workspaces[0], last.Workspaces[0]} {
		require(summary.Image == "sdk:fixture" && summary.RecordedExpiresAt.Equal(time.Unix(seconds, nanos)),
			"Workspace summary returned incorrect image or recorded expiry: %+v", summary)
	}
	require(must(workspaces.Run(ctx, space.ID, []string{"sdk-finish"}, nil)) == 0, "Workspace returned a nonzero fixture exit code")

	commandCtx, cancelCommand := context.WithCancel(ctx)
	defer cancelCommand()
	commandResult := make(chan error, 1)
	go func() {
		_, err := workspaces.Run(commandCtx, space.ID, []string{"sdk-cancel"}, nil)
		commandResult <- err
	}()
	startedClient := &http.Client{Timeout: 5 * time.Second}
	started := must(startedClient.Get(os.Getenv("AGENT_BOARD_SDK_COMMAND_STARTED_URL")))
	started.Body.Close()
	require(started.StatusCode == http.StatusNoContent, "Workspace command did not start: %s", started.Status)
	cancelCommand()
	err := <-commandResult
	require(status.Code(err) == codes.Canceled, "Workspace Run cancellation status: %v", err)
	log.Println("Workspace: timed fixture create/get, reported exit code, and in-flight stream cancellation")
	return space
}

func execution(ctx context.Context, execution *agentboard.Execution, workspaceID string) {
	taskID, first, second := os.Getenv("AGENT_BOARD_SDK_TASK"), os.Getenv("AGENT_BOARD_SDK_FIRST"), os.Getenv("AGENT_BOARD_SDK_SECOND")
	page := must(execution.Runs.ListIDs(ctx, taskID, "", 1))
	require(slices.Equal(page.IDs, []string{first}) && page.NextAfterRunID != "", "wrong first page: %+v", page)
	page = must(execution.Runs.ListIDs(ctx, taskID, page.NextAfterRunID, 1))
	require(slices.Equal(page.IDs, []string{second}) && page.NextAfterRunID == "", "wrong last page: %+v", page)
	var ids []string
	for id, err := range execution.Runs.IDs(ctx, taskID, 1) {
		check(err)
		ids = append(ids, id)
	}
	require(slices.Equal(ids, []string{first, second}), "wrong lazy Run ID traversal: %v", ids)
	var input bytes.Buffer
	for chunk, err := range execution.Runs.Read(ctx, first, agentboard.RunInput) {
		check(err)
		input.Write(chunk)
	}
	require(bytes.Equal(input.Bytes(), bytes.Repeat([]byte{0, 255, 128, 65}, 65537)), "incomplete run input")
	argv := []string{"sdk-cancel"}
	timeout := 37*time.Second + 123*time.Millisecond
	task := must(execution.Tasks.Create(ctx, "go-task", agentboard.TaskSpec{
		WorkspaceID: workspaceID, Argv: argv, RunTimeout: timeout,
		Schedule: agentboard.Schedule{Kind: agentboard.ScheduleManual},
	}))
	gotTask := must(execution.Tasks.Get(ctx, task.ID))
	require(task.ID != "" && reflect.DeepEqual(task, gotTask) && task.Spec.WorkspaceID == workspaceID &&
		slices.Equal(task.Spec.Argv, argv) && task.Spec.RunTimeout == timeout &&
		task.Spec.Schedule.Kind == agentboard.ScheduleManual && task.InitialRunID == "",
		"Execution returned incorrect manual task: create=%+v get=%+v", task, gotTask)
	taskPage := must(execution.Tasks.List(ctx, workspaceID, "", 0))
	require(len(taskPage.Tasks) == 1 && taskPage.Tasks[0].ID == task.ID &&
		taskPage.Tasks[0].WorkspaceID == workspaceID && taskPage.Tasks[0].ScheduleKind == agentboard.ScheduleManual,
		"wrong Tasks for Workspace %s: %+v", workspaceID, taskPage)
	require(len(must(execution.Tasks.List(ctx, workspaceID+"-missing", "", 0)).Tasks) == 0,
		"Task discovery ignored exact Workspace filter")
	match := must(execution.Tasks.Search(ctx, workspaceID, " CANCEL ", "", 0))
	require(len(match.Tasks) == 1 && match.Tasks[0].ID == task.ID && match.NextPageToken == "",
		"Task search did not match its executable and Workspace: %+v", match)
	_, err := execution.Tasks.Get(ctx, "no-such-sdk-task")
	require(status.Code(err) == codes.NotFound, "Execution unknown task status: %v", err)
	start := must(execution.Runs.Start(ctx, task.ID, "go-run", []byte{0, 0xff, 0x80}))
	get := must(execution.Runs.Get(ctx, start.ID))
	require(get.ID == start.ID && get.TaskID == task.ID && bytes.Equal(get.Input, []byte{0, 0xff, 0x80}), "wrong run: %+v", get)
	replay := must(execution.Runs.StartSummary(ctx, task.ID, "go-run", []byte{0, 0xff, 0x80}))
	summary := must(execution.Runs.Summary(ctx, start.ID))
	require(replay.ID == start.ID && summary.ID == start.ID && summary.TaskID == task.ID && !summary.CreatedAt.IsZero(),
		"wrong replay or Run summary: replay=%+v summary=%+v", replay, summary)
	runPage := must(execution.Runs.ListSummaries(ctx, task.ID, "", 0))
	require(len(runPage.Runs) == 1 && runPage.Runs[0].ID == start.ID && runPage.Runs[0].TaskID == task.ID &&
		len(runPage.Parents) == 1 && runPage.Parents[0].ID == task.ID && runPage.Parents[0].Executable == argv[0],
		"wrong Run summaries for Task %s: %+v", task.ID, runPage)
	runs := must(execution.Runs.List(ctx, task.ID))
	require(len(runs) == 1 && runs[0].ID == start.ID, "wrong Run list: %+v", runs)
	compact := must(execution.Runs.CancelSummary(ctx, start.ID))
	require(compact.ID == start.ID && compact.State == "canceled" && !compact.FinishedAt.IsZero() &&
		slices.Contains([]string{"", "pending", "confirmed", "unconfirmed"}, compact.CommandStop),
		"wrong compact cancellation: %+v", compact)
	canceled := must(execution.Runs.Cancel(ctx, start.ID))
	require(canceled.ID == start.ID && canceled.State == "canceled" && !canceled.FinishedAt.IsZero(), "Execution did not record cancel: %+v", canceled)
	log.Println("Execution: task policy, paginated Run IDs, binary stream and explicit cancel")
}

func worker(ctx context.Context, app *agentboard.AgentBoard, endpoint agentboard.Endpoint, executionRole agentboard.EndpointOverride, workload, workspaceID string) {
	const topic, sub, key = "go-wake-topic", "go-wake-sub", "sdk-wake"
	actor := must(agentboard.New(agentboard.Config{
		Namespace: "sdk-smoke",
		Endpoint:  endpoint, Execution: executionRole, Inbox: agentboard.EndpointOverride{Token: workload},
	}))
	check(actor.Inbox.Subscribe(ctx, topic, sub))
	task := must(actor.Execution.Tasks.Create(ctx, "go-worker-task", agentboard.TaskSpec{
		WorkspaceID: workspaceID, Argv: []string{"sdk-wait-once"},
		Schedule: agentboard.Schedule{Kind: agentboard.ScheduleManual}, RunTimeout: 40 * time.Second,
		SignalSubscriptionID: sub, SignalPublisher: &agentboard.Publisher{Kind: "user", SubjectID: "sdk-consumer"},
	}))
	input := bytes.Repeat([]byte{0xfe}, (2<<20)+1)
	checkpoint := bytes.Repeat([]byte{0x80}, 2<<20)
	start := must(actor.Execution.Runs.Start(ctx, task.ID, "go-worker-run", input))
	var active *agentboard.Run
	for {
		active = must(actor.Execution.Runs.Get(ctx, start.ID))
		if active.ActiveAttemptID != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	query := url.Values{"run_id": {start.ID}, "attempt_id": {active.ActiveAttemptID}}
	started := must((&http.Client{Timeout: 5 * time.Second}).Get(os.Getenv("AGENT_BOARD_SDK_WORKER_STARTED_URL") + "?" + query.Encode()))
	started.Body.Close()
	require(started.StatusCode == http.StatusNoContent, "worker attempt did not reach the sandbox: %s", started.Status)
	program := actor.Execution.Worker(endpoint.Token, start.ID, active.ActiveAttemptID)
	wrong := actor.Execution.Worker(workload, start.ID, active.ActiveAttemptID)
	err := wrong.Checkpoint(ctx, []byte("not owner"))
	require(status.Code(err) == codes.PermissionDenied, "worker accepted wrong principal: %v", err)
	check(program.Checkpoint(ctx, checkpoint))
	check(program.PrepareWait(ctx, key))
	check(program.Park(ctx, key))

	noSnapshot, err := actor.Execution.Runs.Get(ctx, start.ID)
	require(noSnapshot == nil && status.Code(err) == codes.ResourceExhausted, "oversized Run unexpectedly fit unary Get: %v", err)
	bounded, err := actor.Execution.Runs.Wait(ctx, start.ID, agentboard.WaitOptions{MaxSnapshotBytes: 128 << 10})
	require(bounded == nil && status.Code(err) == codes.ResourceExhausted, "Wait returned a partial snapshot or wrong error: %v", err)
	short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	timed, err := actor.Execution.Runs.Wait(short, start.ID, agentboard.WaitOptions{})
	stop()
	require(timed == nil && status.Code(err) == codes.DeadlineExceeded, "Wait did not time out locally: %v", err)
	check(actor.Close())
	_, err = actor.Execution.Runs.Get(ctx, start.ID)
	require(status.Code(err) == codes.FailedPrecondition, "closed AgentBoard still accepts operations: %v", err)
	require(must(app.Workspaces.Get(ctx, workspaceID)).ID == workspaceID, "Close deleted the workspace")
	signal := must(json.Marshal(agentboard.JSON{"run_id": start.ID, "wait_key": key, "payload": agentboard.JSON{"ready": true}}))
	check(app.Inbox.Publish(ctx, topic, "go-wake-message", signal))
	finished := must(app.Execution.Runs.Wait(ctx, start.ID, agentboard.WaitOptions{}))
	require(finished.ID == start.ID && finished.State == "succeeded" && finished.ExitCode != nil && *finished.ExitCode == 0 &&
		bytes.Equal(finished.Input, input) && bytes.Equal(finished.Checkpoint, checkpoint) && string(finished.SignalPayload) == `{"ready":true}`,
		"Wait lost original Run identity, exit status, or bytes after wake: state=%s", finished.State)
	attempts := must(app.Execution.Runs.ListAttempts(ctx, start.ID))
	require(len(attempts) == 2 && attempts[0].ID == active.ActiveAttemptID && attempts[0].State == "waiting" &&
		attempts[0].Number == 1 && attempts[0].ResumedAsAttempt == 2 && attempts[0].RetriedAsAttempt == 0 &&
		attempts[1].Number == 2 && attempts[1].ID != attempts[0].ID && attempts[1].State == "succeeded", "Run did not resume in a second attempt: %+v", attempts)
	stale := app.Execution.Worker(endpoint.Token, start.ID, active.ActiveAttemptID)
	err = stale.PrepareWait(ctx, "stale-key")
	require(status.Code(err) == codes.FailedPrecondition, "worker accepted a stale attempt: %v", err)
	log.Println("Worker: owner checkpoint, prepare, park, bounded Wait fallback, and Inbox wake of the same Run")
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}

func require(ok bool, format string, args ...any) {
	if !ok {
		log.Fatalf(format, args...)
	}
}
