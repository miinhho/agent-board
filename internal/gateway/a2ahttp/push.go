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

func (p PushPolicy) compile() (string, map[destinationKey]string, error) {
	if err := gateway.ValidateA2AHTTPS(p.RelayURL); err != nil {
		return "", nil, err
	}
	u, _ := url.Parse(p.RelayURL)
	if u.Path == "" || len(p.Destinations) == 0 {
		return "", nil, fmt.Errorf("%w: push requires a callback path and approved destinations", gateway.ErrInvalid)
	}
	approved := make(map[destinationKey]string, len(p.Destinations))
	for _, d := range p.Destinations {
		if !identity.ValidNamespace(d.Namespace) || gateway.ValidateID(d.Capability) != nil || gateway.ValidateA2AHTTPS(d.Upstream) != nil || gateway.ValidateA2AHTTPS(d.URL) != nil || d.URL == p.RelayURL || !safeHeaderToken(d.Bearer) {
			return "", nil, fmt.Errorf("%w: invalid push destination policy", gateway.ErrInvalid)
		}
		k := destinationKey{d.Namespace, d.Capability, d.Upstream, d.URL}
		if _, ok := approved[k]; ok {
			return "", nil, fmt.Errorf("%w: duplicate push destination", gateway.ErrInvalid)
		}
		approved[k] = d.Bearer
	}
	return u.Path, approved, nil
}

type PushDestination struct {
	Namespace  string `json:"namespace"`
	Capability string `json:"capability"`
	Upstream   string `json:"upstream"`
	URL        string `json:"url"`
	Bearer     string `json:"bearer"`
}
type destinationKey struct{ namespace, capability, upstream, url string }
type PushRelay struct {
	service  *gateway.Service
	client   *http.Client
	relayURL string
	path     string
	approved map[destinationKey]string
	admit    func(identity.Actor) bool
}

func NewPushRelay(s *gateway.Service, policy PushPolicy, transport http.RoundTripper, admit func(identity.Actor) bool) (*PushRelay, error) {
	if admit == nil {
		return nil, fmt.Errorf("%w: push requires namespace admission", gateway.ErrInvalid)
	}
	path, approved, err := policy.compile()
	if err != nil {
		return nil, err
	}
	return &PushRelay{s, upstreamhttp.NewClient(transport), policy.RelayURL, path, approved, admit}, nil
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
func (r *PushRelay) Handler(id string, resolve gateway.PrincipalResolver) (http.Handler, error) {
	return newHandler(r.service, id, resolve, r.client.Transport, r)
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
	return t, nil
}
func config(task a2a.TaskID, b gateway.PushBinding) *a2a.PushConfig {
	return &a2a.PushConfig{TaskID: task, ID: b.ID, URL: b.Destination, Token: b.Token, Auth: &a2a.PushAuthInfo{Scheme: "Bearer"}}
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
	if h.push.approved[destinationKey{p.Namespace, h.capabilityID, t.Endpoint, req.URL}] == "" || (req.ID != "" && gateway.ValidateID(req.ID) != nil) || (req.Token != "" && !safeHeaderToken(req.Token)) || req.Auth != nil && (!strings.EqualFold(req.Auth.Scheme, "Bearer") || req.Auth.Credentials != "") {
		return nil, a2a.ErrInvalidParams
	}
	upctx, cancel := context.WithTimeout(ctx, upstreamhttp.Timeout)
	defer cancel()
	deadline, _ := upctx.Deadline()
	r, err := t.Reserve(upctx, gateway.PushBinding{ID: req.ID, Destination: req.URL, Token: req.Token}, deadline)
	if err != nil {
		return nil, publicError(err)
	}
	if r.Credential == "" {
		return config(req.TaskID, r.PushBinding), nil
	}
	upstream := &a2a.PushConfig{TaskID: a2a.TaskID(t.UpstreamID), ID: r.RemoteID, URL: h.push.relayURL, Auth: &a2a.PushAuthInfo{Scheme: "Bearer", Credentials: r.Credential}}
	var result *a2a.PushConfig
	outcome := gateway.PushUncertain
	lookup := func() (*a2a.PushConfig, error) {
		return callUnary[a2a.PushConfig](upctx, h.upstream, t.Endpoint, "GetTaskPushNotificationConfig", &a2a.GetTaskPushConfigRequest{TaskID: upstream.TaskID, ID: r.RemoteID})
	}
	if r.Retry {
		// The earlier Create may have succeeded before its acknowledgement was lost.
		result, err = lookup()
		if errors.Is(err, a2a.ErrTaskNotFound) {
			err = nil
		}
	}
	if result == nil && err == nil {
		result, err = callUnary[a2a.PushConfig](upctx, h.upstream, t.Endpoint, "CreateTaskPushNotificationConfig", upstream)
		if err != nil && r.Retry {
			// The first Create can commit after our Get returned not found.
			// Even a duplicate-ID rejection cannot settle the original attempt.
			result, err = lookup()
			if err != nil {
				err = a2a.ErrInternalError
			}
		} else if errors.Is(err, a2a.ErrInvalidParams) || errors.Is(err, a2a.ErrTaskNotFound) || errors.Is(err, a2a.ErrPushNotificationNotSupported) || errors.Is(err, a2a.ErrUnsupportedOperation) {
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
	if settleErr := t.Settle(settle, r, outcome); settleErr != nil {
		return nil, publicError(settleErr)
	}
	if err != nil {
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
	rows, err := t.Bindings(ctx, req.PageToken, n+1)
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
	_, err = callUnary[struct{}](ctx, h.upstream, t.Endpoint, "DeleteTaskPushNotificationConfig", &a2a.DeleteTaskPushConfigRequest{TaskID: a2a.TaskID(t.UpstreamID), ID: b.RemoteID})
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
	authorize := func() (gateway.PushDelivery, string) {
		d, err := r.service.ResolvePushDelivery(req.Context(), auth)
		if err != nil {
			if errors.Is(err, gateway.ErrNotFound) {
				w.WriteHeader(http.StatusUnauthorized)
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			return gateway.PushDelivery{}, ""
		}
		if !r.admit(d.Owner) {
			w.WriteHeader(http.StatusUnauthorized)
			return gateway.PushDelivery{}, ""
		}
		bearer := r.approved[destinationKey{d.Owner.Namespace, d.Capability, d.Endpoint, d.Destination}]
		if bearer == "" {
			w.WriteHeader(http.StatusForbidden)
		}
		return d, bearer
	}
	d, bearer := authorize()
	if bearer == "" {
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
	if _, bearer := authorize(); bearer == "" {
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
