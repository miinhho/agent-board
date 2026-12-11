package a2ahttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/ingress"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type PushPolicy struct {
	RelayURL     string            `json:"relay_url"`
	Destinations []PushDestination `json:"destinations"`
}

// Validate checks the push policy without constructing a relay or contacting
// any upstream or callback destination.
func (p PushPolicy) Validate() error {
	_, _, err := p.compile()
	return err
}

func (p PushPolicy) compile() (string, map[PushScope]string, error) {
	u, err := gateway.ParseA2AEndpoint(p.RelayURL)
	if err != nil {
		return "", nil, err
	}
	if u.Path == "" || len(p.Destinations) == 0 {
		return "", nil, fmt.Errorf("%w: push requires a callback path and approved destinations", gateway.ErrInvalid)
	}
	approved := make(map[PushScope]string, len(p.Destinations))
	for _, d := range p.Destinations {
		if _, _, err := d.endpoints(p.RelayURL); err != nil || !safeHeaderToken(d.Bearer) {
			return "", nil, fmt.Errorf("%w: invalid push destination policy", gateway.ErrInvalid)
		}
		if _, ok := approved[d.PushScope]; ok {
			return "", nil, fmt.Errorf("%w: duplicate push destination", gateway.ErrInvalid)
		}
		approved[d.PushScope] = d.Bearer
	}
	return u.Path, approved, nil
}

// PushScope is the exact authorization tuple; normalized origins are only for TLS pinning.
type PushScope struct {
	Namespace  string `json:"namespace"`
	Capability string `json:"capability"`
	Upstream   string `json:"upstream"`
	URL        string `json:"url"`
}

func (s PushScope) endpoints(relayURL string) (upstream, destination *url.URL, err error) {
	if !identity.ValidNamespace(s.Namespace) || gateway.ValidateID(s.Capability) != nil || s.URL == relayURL {
		return nil, nil, gateway.ErrInvalid
	}
	upstream, err = gateway.ParseA2AEndpoint(s.Upstream)
	if err != nil {
		return nil, nil, err
	}
	destination, err = gateway.ParseA2AEndpoint(s.URL)
	return upstream, destination, err
}

type PushDestination struct {
	PushScope
	Bearer string `json:"bearer"`
}

type PushRelay struct {
	service   *gateway.Service
	client    *http.Client
	relayURL  string
	path      string
	approved  map[PushScope]string
	check     func(context.Context, identity.Actor, gateway.PushCredentialRef) error
	installed bool
}

func NewPushRelay(s *gateway.Service, policy PushPolicy, transport http.RoundTripper, admit func(identity.Actor) bool) (*PushRelay, error) {
	if admit == nil {
		return nil, fmt.Errorf("%w: push requires namespace admission", gateway.ErrInvalid)
	}
	return newPushRelay(s, policy, transport, func(_ context.Context, actor identity.Actor, _ gateway.PushCredentialRef) error {
		if !admit(actor) {
			return gateway.ErrForbidden
		}
		return nil
	}, false)
}

type PushAccess struct {
	AuthorityID     string
	CheckCredential func(context.Context, string, identity.Actor, string) error
}

// NewInstalledPushRelay requires live Access and a dedicated pinned transport.
func NewInstalledPushRelay(s *gateway.Service, policy PushPolicy, transport *PushTransport, authority PushAccess) (*PushRelay, error) {
	if authority.CheckCredential == nil {
		return nil, gateway.ErrAuthorityUnavailable
	}
	if transport == nil {
		return nil, fmt.Errorf("%w: installed push requires a transport and live Access", gateway.ErrInvalid)
	}
	return newPushRelay(s, policy, transport, authority.check, true)
}

func (a PushAccess) check(ctx context.Context, owner identity.Actor, ref gateway.PushCredentialRef) error {
	if ref.AuthorityID != a.AuthorityID {
		return gateway.ErrForbidden
	}
	call, cancel := context.WithTimeout(ctx, access.DecisionTimeout)
	defer cancel()
	err := a.CheckCredential(call, ref.AuthorityID, owner, ref.CredentialID)
	if err == nil && call.Err() == nil {
		return nil
	}
	if errors.Is(err, access.ErrPermissionDenied) {
		return gateway.ErrForbidden
	}
	return gateway.ErrAuthorityUnavailable
}

func newPushRelay(s *gateway.Service, policy PushPolicy, transport http.RoundTripper, check func(context.Context, identity.Actor, gateway.PushCredentialRef) error, installed bool) (*PushRelay, error) {
	path, approved, err := policy.compile()
	if err != nil {
		return nil, err
	}
	return &PushRelay{service: s, client: upstreamhttp.NewClient(transport), relayURL: policy.RelayURL, path: path, approved: approved, check: check, installed: installed}, nil
}

type pushCredentialKey struct{}

// WithPushCredential attaches nonsecret creator metadata from HTTP admission.
func WithPushCredential(ctx context.Context, ref gateway.PushCredentialRef) context.Context {
	return context.WithValue(ctx, pushCredentialKey{}, ref)
}

func safeHeaderToken(s string) bool {
	if len(s) == 0 || len(s) > 4096 {
		return false
	}
	for i := range len(s) {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}
func (r *PushRelay) Path() string { return r.path }
func (r *PushRelay) Handler(id string, resolve gateway.PrincipalResolver, upstream http.RoundTripper) (http.Handler, error) {
	return mountedHandler(r.service, id, resolve, upstream, r, nil)
}

func (h *messageEndpoint) pushTask(ctx context.Context, namespace string, id a2a.TaskID) (gateway.PushTask, error) {
	if namespace != "" || id == "" {
		return gateway.PushTask{}, a2a.ErrInvalidParams
	}
	t, err := h.service.ResolvePushTask(ctx, ingress.Principal(ctx), h.capabilityID, string(id))
	if err != nil {
		return t, publicError(err)
	}
	if h.push == nil {
		return t, a2a.ErrPushNotificationNotSupported
	}
	if err := checkVerification(ctx, t.A2ATaskRoute); err != nil {
		return t, err
	}
	return t, nil
}
func config(task a2a.TaskID, b gateway.PushBinding) *a2a.PushConfig {
	return &a2a.PushConfig{TaskID: task, ID: b.ID, URL: b.Destination, Token: b.Token, Auth: &a2a.PushAuthInfo{Scheme: "Bearer"}}
}

func (h *messageEndpoint) pushFence(ctx context.Context, id a2a.TaskID, task gateway.PushTask) func(context.Context) error {
	if fence := h.dispatchCheck(ctx, taskScope{id: id, route: task.A2ATaskRoute}); fence != nil {
		return fence
	}
	return func(context.Context) error {
		if h.push.installed {
			return gateway.ErrAuthorityUnavailable
		}
		return nil
	}
}

func (h *messageEndpoint) CreateTaskPushConfig(ctx context.Context, req *a2a.PushConfig) (*a2a.PushConfig, error) {
	if req == nil {
		return nil, a2a.ErrInvalidParams
	}
	t, err := h.pushTask(ctx, req.Tenant, req.TaskID)
	if err != nil {
		return nil, err
	}
	p := ingress.Principal(ctx)
	_, supported, err := h.service.A2AFeatures(ctx, p, h.capabilityID, t.Endpoint)
	if err != nil {
		return nil, publicError(err)
	}
	if !supported {
		return nil, a2a.ErrPushNotificationNotSupported
	}
	if h.push.approved[PushScope{p.Namespace, h.capabilityID, t.Endpoint, req.URL}] == "" || (req.ID != "" && gateway.ValidateID(req.ID) != nil) || (req.Token != "" && !safeHeaderToken(req.Token)) || req.Auth != nil && (!strings.EqualFold(req.Auth.Scheme, "Bearer") || req.Auth.Credentials != "") {
		return nil, a2a.ErrInvalidParams
	}
	binding := gateway.PushBinding{ID: req.ID, Destination: req.URL, Token: req.Token}
	if h.push.installed {
		binding.Access, _ = ctx.Value(pushCredentialKey{}).(gateway.PushCredentialRef)
		binding.RelayURL = h.push.relayURL
		if !binding.Access.Bound() {
			return nil, admissionUnavailable()
		}
	}
	fence := h.pushFence(ctx, req.TaskID, t)
	if err := fence(ctx); err != nil {
		return nil, publicError(err)
	}
	upctx, cancel := context.WithTimeout(ctx, upstreamhttp.Timeout)
	defer cancel()
	deadline, _ := upctx.Deadline()
	r, err := t.Reserve(upctx, binding, deadline)
	if err != nil {
		if errors.Is(err, gateway.ErrConflict) {
			return nil, a2a.NewError(a2a.ErrUnsupportedOperation, "Push registration conflicts with an existing binding").
				WithErrorInfoMeta(map[string]string{"agentBoardPush": "conflict"})
		}
		return nil, publicError(err)
	}
	if r.Credential == "" {
		if err := fence(ctx); err != nil {
			return nil, publicError(err)
		}
		return config(req.TaskID, r.PushBinding), nil
	}
	upstream := &a2a.PushConfig{TaskID: a2a.TaskID(t.UpstreamID), ID: r.RemoteID, URL: h.push.relayURL, Auth: &a2a.PushAuthInfo{Scheme: "Bearer", Credentials: r.Credential}}
	var result *a2a.PushConfig
	outcome := gateway.PushUncertain
	var fenceErr error
	beforeSend := func(ctx context.Context) error {
		fenceErr = fence(ctx)
		return fenceErr
	}
	lookup := func() (*a2a.PushConfig, error) {
		return callUnary[a2a.PushConfig](upctx, h.push.client, t.Endpoint, "GetTaskPushNotificationConfig", &a2a.GetTaskPushConfigRequest{TaskID: upstream.TaskID, ID: r.RemoteID}, beforeSend)
	}
	if r.Retry {
		// The earlier Create may have succeeded before its acknowledgement was lost.
		result, err = lookup()
		if errors.Is(err, a2a.ErrTaskNotFound) {
			err = nil
		}
	}
	if result == nil && err == nil {
		result, err = callUnary[a2a.PushConfig](upctx, h.push.client, t.Endpoint, "CreateTaskPushNotificationConfig", upstream, beforeSend)
		if fenceErr == nil && err != nil && r.Retry {
			// The first Create can commit after our Get returned not found.
			// Even a duplicate-ID rejection cannot settle the original attempt.
			result, err = lookup()
			if err != nil {
				err = a2a.ErrInternalError
			}
		} else if fenceErr == nil && (errors.Is(err, a2a.ErrInvalidParams) || errors.Is(err, a2a.ErrTaskNotFound) || errors.Is(err, a2a.ErrPushNotificationNotSupported) || errors.Is(err, a2a.ErrUnsupportedOperation)) {
			outcome = gateway.PushRejected
		}
	}
	if err == nil && (result.ID != r.RemoteID || result.TaskID != upstream.TaskID || result.URL != upstream.URL) {
		err = a2a.ErrInternalError
	}
	if err == nil {
		outcome = gateway.PushConfirmed
	}
	// A disconnected caller can lose the response, but not the provider's
	// known decision. Keep transport failures recoverable under the same ID.
	settle, stop := context.WithTimeout(context.WithoutCancel(ctx), upstreamhttp.Timeout)
	defer stop()
	settleErr := t.Settle(settle, r, outcome)
	if fenceErr != nil {
		return nil, publicError(fenceErr)
	}
	if settleErr != nil {
		return nil, publicError(settleErr)
	}
	if err != nil {
		return nil, publicError(err)
	}
	if err := fence(ctx); err != nil {
		return nil, publicError(err)
	}
	return config(req.TaskID, r.PushBinding), nil
}
func (h *messageEndpoint) GetTaskPushConfig(ctx context.Context, req *a2a.GetTaskPushConfigRequest) (*a2a.PushConfig, error) {
	if req == nil || req.ID == "" {
		return nil, a2a.ErrInvalidParams
	}
	t, err := h.pushTask(ctx, req.Tenant, req.TaskID)
	if err != nil {
		return nil, err
	}
	b, err := t.Binding(ctx, req.ID)
	if err != nil {
		return nil, publicError(err)
	}
	if b.Access.Bound() != h.push.installed {
		return nil, a2a.ErrTaskNotFound
	}
	if err := h.pushFence(ctx, req.TaskID, t)(ctx); err != nil {
		return nil, publicError(err)
	}
	return config(req.TaskID, b), nil
}
func (h *messageEndpoint) ListTaskPushConfigs(ctx context.Context, req *a2a.ListTaskPushConfigRequest) (*a2a.ListTaskPushConfigResponse, error) {
	if req == nil || req.PageSize < 0 || req.PageSize > 100 {
		return nil, a2a.ErrInvalidParams
	}
	t, err := h.pushTask(ctx, req.Tenant, req.TaskID)
	if err != nil {
		return nil, err
	}
	n := req.PageSize
	if n == 0 {
		n = 50
	}
	rows, err := t.Bindings(ctx, req.PageToken, n+1, h.push.installed)
	if err != nil {
		return nil, publicError(err)
	}
	out := &a2a.ListTaskPushConfigResponse{Configs: make([]*a2a.PushConfig, 0, min(n, len(rows)))}
	if len(rows) > n {
		rows = rows[:n]
		out.NextPageToken = rows[n-1].ID
	}
	for _, b := range rows {
		out.Configs = append(out.Configs, config(req.TaskID, b))
	}
	if err := h.pushFence(ctx, req.TaskID, t)(ctx); err != nil {
		return nil, publicError(err)
	}
	return out, nil
}
func (h *messageEndpoint) DeleteTaskPushConfig(ctx context.Context, req *a2a.DeleteTaskPushConfigRequest) error {
	if req == nil || req.ID == "" {
		return a2a.ErrInvalidParams
	}
	t, err := h.pushTask(ctx, req.Tenant, req.TaskID)
	if err != nil {
		return err
	}
	b, err := t.Binding(ctx, req.ID)
	if err != nil {
		return publicError(err)
	}
	if b.Access.Bound() != h.push.installed {
		return a2a.ErrTaskNotFound
	}
	var fenceErr error
	fence := h.pushFence(ctx, req.TaskID, t)
	_, err = callUnary[struct{}](ctx, h.push.client, t.Endpoint, "DeleteTaskPushNotificationConfig", &a2a.DeleteTaskPushConfigRequest{TaskID: a2a.TaskID(t.UpstreamID), ID: b.RemoteID}, func(ctx context.Context) error {
		fenceErr = fence(ctx)
		return fenceErr
	})
	if fenceErr != nil {
		return publicError(fenceErr)
	}
	if err != nil && !errors.Is(err, a2a.ErrTaskNotFound) {
		return publicError(err)
	}
	if err := t.Remove(ctx, b); err != nil {
		return publicError(err)
	}
	return nil
}

func (r *PushRelay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	auth, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok || !safeHeaderToken(auth) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	resolve := func() (gateway.PushDelivery, bool) {
		d, err := r.service.ResolvePushDelivery(req.Context(), auth)
		switch {
		case errors.Is(err, gateway.ErrNotFound), err == nil && (d.Access.Bound() != r.installed || r.installed && d.RelayURL != r.relayURL):
			w.WriteHeader(http.StatusUnauthorized)
		case err != nil:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			return d, true
		}
		return gateway.PushDelivery{}, false
	}
	admit := func(d gateway.PushDelivery) bool {
		err := r.check(req.Context(), d.Owner, d.Access)
		switch {
		case err == nil:
			return true
		case errors.Is(err, gateway.ErrForbidden):
			w.WriteHeader(http.StatusUnauthorized)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		return false
	}
	d, ok := resolve()
	if !ok || !admit(d) {
		return
	}
	bearer := r.approved[PushScope{d.Owner.Namespace, d.Capability, d.Endpoint, d.Destination}]
	if bearer == "" {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	raw, err := boundedBody(req.Body)
	if err != nil {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	var wire wireEvent
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&wire); err != nil || len(bytes.Trim(raw[dec.InputOffset():], " \t\n\r")) != 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ev, err := wire.event()
	if err != nil || projectUpdate(taskScope{id: a2a.TaskID(d.Task), route: d.A2ATaskRoute}, ev) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	body, err := json.Marshal(a2a.StreamResponse{Event: ev})
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ctx, cancel := upstreamhttp.Context(req.Context())
	defer cancel()
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, d.Destination, bytes.NewReader(body))
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	out.Header.Set("Authorization", "Bearer "+bearer)
	out.Header.Set("Content-Type", "application/json")
	if d.Token != "" {
		out.Header.Set("X-A2A-Notification-Token", d.Token)
	}
	// Reading the body may outlive the registration or its owner's grant.
	// A credential names one immutable binding; never use an earlier decision.
	if !admit(d) {
		return
	}
	current, ok := resolve()
	if !ok {
		return
	}
	if current != d {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	resp, err := r.client.Do(out)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
