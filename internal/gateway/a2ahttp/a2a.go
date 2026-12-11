// Package a2ahttp exposes caller-scoped A2A over JSON-RPC/HTTP.
package a2ahttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/ingress"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

// NewHandler binds one capability ID. The HTTP request must have a verified
// principal and permission to invoke that capability before dispatch.
func NewHandler(svc *gateway.Service, capabilityID string, resolve gateway.PrincipalResolver) (http.Handler, error) {
	return NewHandlerWithTransport(svc, capabilityID, resolve, nil)
}

// NewHandlerWithTransport applies the Gateway HTTP policy to transport for
// requests sent by this handler. A nil transport uses the default.
func NewHandlerWithTransport(svc *gateway.Service, capabilityID string, resolve gateway.PrincipalResolver, transport http.RoundTripper) (http.Handler, error) {
	return newHandler(svc, capabilityID, resolve, transport, nil)
}

func newHandler(svc *gateway.Service, capabilityID string, resolve gateway.PrincipalResolver, transport http.RoundTripper, push *PushRelay) (http.Handler, error) {
	return mountedHandler(svc, capabilityID, resolve, transport, push, nil)
}

func mountedHandler(svc *gateway.Service, capabilityID string, resolve gateway.PrincipalResolver, transport http.RoundTripper, push *PushRelay, unwrap func(http.Handler) http.Handler) (http.Handler, error) {
	if err := gateway.ValidateID(capabilityID); err != nil {
		return nil, err
	}
	if resolve == nil {
		return nil, fmt.Errorf("%w: A2A ingress requires a principal resolver", gateway.ErrInvalid)
	}
	handler := a2asrv.NewJSONRPCHandler(&messageEndpoint{
		capabilityID: capabilityID,
		service:      svc,
		upstream:     upstreamhttp.NewClient(transport),
		push:         push,
	})
	next := requireVersion(captureMessageData(handler))
	if unwrap != nil {
		next = unwrap(next)
	}
	return ingress.Authenticate(resolve, func(ctx context.Context, p identity.Actor) error {
		_, err := svc.ResolveA2A(ctx, p, capabilityID)
		return err
	}, next), nil
}

func requireVersion(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		versions := r.Header.Values(a2a.SvcParamVersion)
		if len(versions) == 0 {
			for key, values := range r.URL.Query() {
				if strings.EqualFold(key, a2a.SvcParamVersion) {
					versions = append(versions, values...)
				}
			}
		}
		// Missing and empty versions mean 0.3, which this endpoint does not serve.
		if r.Method != http.MethodPost || len(versions) == 1 && supportsVersion(versions[0]) {
			next.ServeHTTP(w, r)
			return
		}

		// Authenticate already caps the body. Check EOF as well as the envelope
		// so trailing bytes cannot bypass that cap or JSON-RPC validation.
		defer func() { _ = r.Body.Close() }()
		dec := json.NewDecoder(r.Body)
		var req struct {
			JSONRPC string
			Method  string
			ID      rpcRequestID
		}
		code, rpcErr := -32009, a2a.ErrVersionNotSupported
		dec.UseNumber()
		if err := dec.Decode(&req); err != nil {
			var typeErr *json.UnmarshalTypeError
			if errors.As(err, &typeErr) || errors.Is(err, a2a.ErrInvalidParams) {
				code, rpcErr = -32602, a2a.ErrInvalidParams
			} else {
				code, rpcErr = -32700, a2a.ErrParseError
			}
			req.ID = nil
		} else if _, err := dec.Token(); !errors.Is(err, io.EOF) {
			code, rpcErr, req.ID = -32700, a2a.ErrParseError, nil
		} else if len(req.ID) != 0 && strings.ContainsRune("{[tf", rune(req.ID[0])) {
			code, rpcErr, req.ID = -32600, a2a.ErrInvalidRequest, nil
		} else if req.JSONRPC != "2.0" || req.Method == "" {
			code, rpcErr = -32600, a2a.ErrInvalidRequest
		}

		// Keep the caller's ID verbatim, including integers beyond float64 precision.
		type rpcError struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Error   rpcError        `json:"error"`
		}{"2.0", json.RawMessage(req.ID), rpcError{code, rpcErr.Error()}})
	})
}

func supportsVersion(version string) bool {
	suffix, matches := strings.CutPrefix(version, string(a2a.Version))
	if !matches || suffix == "" {
		return matches
	}
	patch, ok := strings.CutPrefix(suffix, ".")
	return ok && patch != "" && (len(patch) == 1 || patch[0] != '0') && strings.Trim(patch, "0123456789") == ""
}

type rpcRequestID json.RawMessage

func (id *rpcRequestID) UnmarshalJSON(raw []byte) error {
	if b := raw[0]; b == '-' || b >= '0' && b <= '9' {
		// Like the SDK, reject numeric overflow during the first decode,
		// before checking for trailing data. Keep accepted numbers verbatim.
		if _, err := strconv.ParseFloat(string(raw), 64); err != nil {
			return a2a.ErrInvalidParams
		}
	}
	return (*json.RawMessage)(id).UnmarshalJSON(raw)
}

func projectMessage(req *a2a.SendMessageRequest) (*a2a.SendMessageRequest, error) {
	if req == nil || req.Message == nil || req.Tenant != "" {
		return nil, fmt.Errorf("%w: expected a message without a namespace selector", gateway.ErrInvalid)
	}
	message := req.Message
	if err := gateway.ValidateID(message.ID); err != nil {
		return nil, err
	}
	if message.Role != a2a.MessageRoleUser || len(message.Parts) == 0 ||
		(message.TaskID == "" && message.ContextID != "") || len(message.ReferenceTasks) != 0 {
		return nil, fmt.Errorf("%w: expected user-role content for a new or owned task", gateway.ErrInvalid)
	}
	if c := req.Config; c != nil && (c.PushConfig != nil || (c.HistoryLength != nil && *c.HistoryLength < 0)) {
		return nil, fmt.Errorf("%w: unsupported A2A message configuration", gateway.ErrInvalid)
	}
	var parts a2a.ContentParts
	for i, part := range message.Parts {
		if part == nil {
			return nil, fmt.Errorf("%w: missing A2A message part", gateway.ErrInvalid)
		}
		switch part.Content.(type) {
		case a2a.Text, a2a.Raw, a2a.Data:
		default:
			return nil, fmt.Errorf("%w: unsupported A2A message part", gateway.ErrInvalid)
		}
		if len(part.Metadata) != 0 {
			if parts == nil {
				parts = slices.Clone(message.Parts)
			}
			clean := *part
			clean.Metadata = nil
			parts[i] = &clean
		}
	}
	if parts == nil && len(message.Metadata) == 0 && len(message.Extensions) == 0 && len(req.Metadata) == 0 {
		return req, nil
	}
	clean := *message
	if parts != nil {
		clean.Parts = parts
	}
	clean.Metadata, clean.Extensions = nil, nil
	return &a2a.SendMessageRequest{Message: &clean, Config: req.Config}, nil
}

type requestJSONKey struct{}

type readerWithClose struct {
	io.Reader
	io.Closer
}

func captureMessageData(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var wire bytes.Buffer
		r.Body = readerWithClose{io.TeeReader(r.Body, &wire), r.Body}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestJSONKey{}, &wire)))
	})
}

// The SDK validates parts using float64. Restore the original numeric tokens
// for data it accepts; this does not widen the SDK's accepted numeric range.
func restoreDataNumbers(ctx context.Context, parts a2a.ContentParts) error {
	var wireParts []struct{ Data json.RawMessage }
	for i, part := range parts {
		if _, ok := part.Content.(a2a.Data); !ok {
			continue
		}
		if wireParts == nil {
			wire := ctx.Value(requestJSONKey{}).(*bytes.Buffer)
			var envelope struct{ Params json.RawMessage }
			if err := json.Unmarshal(wire.Bytes(), &envelope); err != nil {
				return err
			}
			var params struct {
				Message struct {
					Parts []struct{ Data json.RawMessage }
				}
			}
			if err := json.Unmarshal(envelope.Params, &params); err != nil {
				return err
			}
			wireParts = params.Message.Parts
			if len(wireParts) != len(parts) {
				return a2a.ErrInvalidParams
			}
		}
		var value any
		dec := json.NewDecoder(bytes.NewReader(wireParts[i].Data))
		dec.UseNumber()
		if err := dec.Decode(&value); err != nil {
			return err
		}
		part.Content = a2a.Data{Value: value}
	}
	return nil
}

type messageEndpoint struct {
	capabilityID string
	service      *gateway.Service
	upstream     *http.Client
	push         *PushRelay
}

type taskScope struct {
	id      a2a.TaskID
	route   gateway.A2ATaskRoute
	history *int
}

func (h *messageEndpoint) prepareSend(ctx context.Context, req *a2a.SendMessageRequest) (*a2a.SendMessageRequest, taskScope, error) {
	req, err := projectMessage(req)
	if err != nil {
		return nil, taskScope{}, a2a.ErrInvalidParams
	}
	if err := restoreDataNumbers(ctx, req.Message.Parts); err != nil {
		return nil, taskScope{}, a2a.ErrInvalidParams
	}
	p := ingress.Principal(ctx)
	taskID := req.Message.TaskID
	var route gateway.A2ATaskRoute
	if taskID == "" {
		var target gateway.A2ATarget
		target, err = h.service.ResolveA2A(ctx, p, h.capabilityID)
		route.Endpoint, route.RegistryUpstreamID = target.Endpoint, target.UpstreamID
	} else {
		route, err = h.service.ResolveA2ATask(ctx, p, h.capabilityID, string(taskID))
	}
	if err != nil {
		return nil, taskScope{}, publicError(err)
	}
	if err := checkVerification(ctx, route); err != nil {
		return nil, taskScope{}, err
	}
	if req.Message.ContextID != "" && req.Message.ContextID != route.ContextID {
		return nil, taskScope{}, a2a.ErrInvalidParams
	}

	// An upstream may deduplicate by message ID. Preserve the stable scope for
	// new sends and include the local task ID for task-bound messages.
	hash := sha256.New()
	for _, field := range []string{p.Namespace, string(p.Kind), p.SubjectID, h.capabilityID, req.Message.ID} {
		hash.Write([]byte(field))
		hash.Write([]byte{0})
	}
	if taskID != "" {
		hash.Write([]byte(taskID))
	}
	message := *req.Message
	message.ID = hex.EncodeToString(hash.Sum(nil))
	message.TaskID, message.ContextID = a2a.TaskID(route.UpstreamID), route.ContextID
	out := *req
	out.Message = &message
	scope := taskScope{id: taskID, route: route}
	if out.Config != nil {
		scope.history = out.Config.HistoryLength
	}
	return &out, scope, nil
}

func (h *messageEndpoint) SendMessage(ctx context.Context, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	ctx, cancel := context.WithTimeout(ctx, upstreamhttp.Timeout)
	defer cancel()
	out, scope, err := h.prepareSend(ctx, req)
	if err != nil {
		return nil, err
	}
	result, err := h.sendUnary(ctx, scope, out)
	if err != nil {
		return nil, publicError(err)
	}
	switch v := result.(type) {
	case *a2a.Message:
		if err := scope.projectMessage(v); err != nil {
			return nil, err
		}
		return v, nil
	case *a2a.Task:
		if err := h.mapTask(ctx, &scope, v); err != nil {
			return nil, err
		}
		if out.Config != nil && out.Config.ReturnImmediately {
			return v, nil
		}
		for !v.Status.State.Terminal() && !interrupted(v.Status.State) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			if gateway.DispatchAdmissionFrom(ctx) == nil {
				v, err = h.GetTask(ctx, &a2a.GetTaskRequest{ID: scope.id, HistoryLength: scope.history})
			} else {
				v, err = h.getTask(ctx, scope)
			}
			if err != nil {
				return nil, err
			}
		}
		return v, nil
	default:
		return nil, a2a.ErrInternalError
	}
}

func interrupted(s a2a.TaskState) bool {
	return s == a2a.TaskStateInputRequired || s == a2a.TaskStateAuthRequired
}

func (h *messageEndpoint) mapTask(ctx context.Context, s *taskScope, t *a2a.Task) error {
	if s.id == "" {
		s.route.UpstreamID, s.route.ContextID = string(t.ID), t.ContextID
		id, err := h.service.BindA2ATask(ctx, ingress.Principal(ctx), h.capabilityID, s.route)
		if err != nil {
			return publicError(err)
		}
		s.id = a2a.TaskID(id)
	} else if !matchesTask(t, s.route) {
		return a2a.ErrInternalError
	}
	projectTask(t, s.id, s.history)
	return nil
}

func (s taskScope) projectMessage(m *a2a.Message) error {
	if m.Role != a2a.MessageRoleAgent {
		return a2a.ErrInternalError
	}
	if s.id != "" && ((m.TaskID != "" && string(m.TaskID) != s.route.UpstreamID) || (m.ContextID != "" && m.ContextID != s.route.ContextID)) {
		return a2a.ErrInternalError
	}
	projectReplyMessage(m, a2a.TaskID(s.route.UpstreamID), s.id, s.route.ContextID)
	return nil
}

func (h *messageEndpoint) taskScope(ctx context.Context, namespace string, id a2a.TaskID) (taskScope, error) {
	if namespace != "" || id == "" {
		return taskScope{}, a2a.ErrInvalidParams
	}
	route, err := h.service.ResolveA2ATask(ctx, ingress.Principal(ctx), h.capabilityID, string(id))
	if err != nil {
		return taskScope{}, publicError(err)
	}
	return taskScope{id: id, route: route}, nil
}

func projectUpdate(s taskScope, ev a2a.Event) error {
	if info := ev.TaskInfo(); s.id == "" || string(info.TaskID) != s.route.UpstreamID || info.ContextID != s.route.ContextID {
		return a2a.ErrInternalError
	}
	switch e := ev.(type) {
	case *a2a.TaskStatusUpdateEvent:
		e.TaskID = s.id
		projectReplyMessage(e.Status.Message, a2a.TaskID(s.route.UpstreamID), s.id, s.route.ContextID)
	case *a2a.TaskArtifactUpdateEvent:
		e.TaskID = s.id
	case *a2a.Task:
		projectTask(e, s.id, s.history)
	case *a2a.Message:
		return s.projectMessage(e)
	}
	return nil
}

func publicError(err error) error {
	switch {
	case errors.Is(err, gateway.ErrAuthorityUnavailable):
		return admissionUnavailable()
	case errors.Is(err, errStaleVerification):
		return a2a.NewError(a2a.ErrUnsupportedOperation, "A2A verification selection changed").
			WithErrorInfoMeta(map[string]string{"agentBoardVerification": "stale"})
	case errors.Is(err, gateway.ErrInvalid), errors.Is(err, a2a.ErrInvalidParams):
		return a2a.ErrInvalidParams
	case errors.Is(err, gateway.ErrNotFound), errors.Is(err, a2a.ErrTaskNotFound):
		return a2a.ErrTaskNotFound
	case errors.Is(err, a2a.ErrTaskNotCancelable):
		return a2a.ErrTaskNotCancelable
	case errors.Is(err, a2a.ErrPushNotificationNotSupported):
		return a2a.ErrPushNotificationNotSupported
	case errors.Is(err, a2a.ErrUnsupportedOperation):
		return a2a.ErrUnsupportedOperation
	case errors.Is(err, a2a.ErrUnsupportedContentType):
		return a2a.ErrUnsupportedContentType
	default:
		return a2a.ErrInternalError
	}
}

func (h *messageEndpoint) GetTask(ctx context.Context, req *a2a.GetTaskRequest) (*a2a.Task, error) {
	if req == nil || req.ID == "" || req.Tenant != "" || (req.HistoryLength != nil && *req.HistoryLength < 0) {
		return nil, a2a.ErrInvalidParams
	}
	scope, err := h.taskScope(ctx, req.Tenant, req.ID)
	if err != nil {
		return nil, err
	}
	if err := checkVerification(ctx, scope.route); err != nil {
		return nil, err
	}
	scope.history = req.HistoryLength
	return h.getTask(ctx, scope)
}

func (h *messageEndpoint) getTask(ctx context.Context, scope taskScope) (*a2a.Task, error) {
	return h.taskUnary(ctx, scope, methodGetTask, &a2a.GetTaskRequest{ID: a2a.TaskID(scope.route.UpstreamID), HistoryLength: scope.history})
}

func (*messageEndpoint) ListTasks(context.Context, *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (h *messageEndpoint) CancelTask(ctx context.Context, req *a2a.CancelTaskRequest) (*a2a.Task, error) {
	if req == nil || req.ID == "" || req.Tenant != "" {
		return nil, a2a.ErrInvalidParams
	}
	scope, err := h.taskScope(ctx, req.Tenant, req.ID)
	if err != nil {
		return nil, err
	}
	return h.taskUnary(ctx, scope, methodCancelTask, &a2a.CancelTaskRequest{ID: a2a.TaskID(scope.route.UpstreamID)})
}

func (*messageEndpoint) GetExtendedAgentCard(context.Context, *a2a.GetExtendedAgentCardRequest) (*a2a.AgentCard, error) {
	return nil, a2a.ErrUnsupportedOperation
}
