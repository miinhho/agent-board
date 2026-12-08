// Package a2ahttp exposes a configured unary A2A profile over JSON-RPC/HTTP.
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
	"iter"
	"net/http"
	"slices"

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
	})
	return ingress.Authenticate(resolve, func(ctx context.Context, p identity.Principal) error {
		_, err := svc.ResolveA2A(ctx, p, capabilityID)
		return err
	}, captureMessageData(handler)), nil
}

func projectMessage(req *a2a.SendMessageRequest) (*a2a.SendMessageRequest, error) {
	if req == nil || req.Message == nil || req.Tenant != "" {
		return nil, fmt.Errorf("%w: expected a message without a tenant selector", gateway.ErrInvalid)
	}
	message := req.Message
	if err := gateway.ValidateID(message.ID); err != nil {
		return nil, err
	}
	if message.Role != a2a.MessageRoleUser || len(message.Parts) == 0 ||
		(message.TaskID == "" && message.ContextID != "") || len(message.ReferenceTasks) != 0 {
		return nil, fmt.Errorf("%w: expected user-role content for a new or owned task", gateway.ErrInvalid)
	}
	if c := req.Config; c != nil && (c.ReturnImmediately || c.PushConfig != nil || (c.HistoryLength != nil && *c.HistoryLength < 0)) {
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
}

func (h *messageEndpoint) SendMessage(ctx context.Context, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	req, err := projectMessage(req)
	if err != nil {
		return nil, a2a.ErrInvalidParams
	}
	if err := restoreDataNumbers(ctx, req.Message.Parts); err != nil {
		return nil, a2a.ErrInvalidParams
	}
	p := ingress.Principal(ctx)
	taskID := req.Message.TaskID
	var route gateway.A2ATaskRoute
	if taskID == "" {
		route.Endpoint, err = h.service.ResolveA2A(ctx, p, h.capabilityID)
	} else {
		route, err = h.service.ResolveA2ATask(ctx, p, h.capabilityID, string(taskID))
	}
	if err != nil {
		return nil, publicError(err)
	}
	if req.Message.ContextID != "" && req.Message.ContextID != route.ContextID {
		return nil, a2a.ErrInvalidParams
	}

	// An upstream may deduplicate by message ID. Preserve the stable scope for
	// new sends and include the local task ID for task-bound messages.
	hash := sha256.New()
	for _, field := range []string{p.TenantID, string(p.Kind), p.SubjectID, h.capabilityID, req.Message.ID} {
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
	result, err := h.sendUnary(ctx, route.Endpoint, &out)
	if err != nil {
		return nil, publicError(err)
	}
	var historyLength *int
	if out.Config != nil {
		historyLength = out.Config.HistoryLength
	}
	switch result := result.(type) {
	case *a2a.Task:
		if taskID == "" {
			id, err := h.service.BindA2ATask(ctx, p, h.capabilityID, gateway.A2ATaskRoute{
				Endpoint: route.Endpoint, UpstreamID: string(result.ID), ContextID: result.ContextID,
			})
			if err != nil {
				return nil, publicError(err)
			}
			taskID = a2a.TaskID(id)
		} else if !matchesTask(result, route) {
			return nil, a2a.ErrInternalError
		}
		projectTask(result, taskID, historyLength)
	case *a2a.Message:
		if taskID != "" && ((result.TaskID != "" && string(result.TaskID) != route.UpstreamID) ||
			(result.ContextID != "" && result.ContextID != route.ContextID)) {
			return nil, a2a.ErrInternalError
		}
		projectReplyMessage(result, a2a.TaskID(route.UpstreamID), taskID, route.ContextID)
	}
	return result, nil
}

func publicError(err error) error {
	switch {
	case errors.Is(err, gateway.ErrInvalid), errors.Is(err, a2a.ErrInvalidParams):
		return a2a.ErrInvalidParams
	case errors.Is(err, gateway.ErrNotFound), errors.Is(err, a2a.ErrTaskNotFound):
		return a2a.ErrTaskNotFound
	case errors.Is(err, a2a.ErrTaskNotCancelable):
		return a2a.ErrTaskNotCancelable
	case errors.Is(err, a2a.ErrUnsupportedOperation):
		return a2a.ErrUnsupportedOperation
	default:
		return a2a.ErrInternalError
	}
}

func (h *messageEndpoint) GetTask(ctx context.Context, req *a2a.GetTaskRequest) (*a2a.Task, error) {
	if req == nil || req.ID == "" || req.Tenant != "" || (req.HistoryLength != nil && *req.HistoryLength < 0) {
		return nil, a2a.ErrInvalidParams
	}
	route, err := h.service.ResolveA2ATask(ctx, ingress.Principal(ctx), h.capabilityID, string(req.ID))
	if err != nil {
		return nil, publicError(err)
	}
	return h.taskUnary(ctx, route, req.ID, methodGetTask, &a2a.GetTaskRequest{ID: a2a.TaskID(route.UpstreamID), HistoryLength: req.HistoryLength}, req.HistoryLength)
}

func (*messageEndpoint) ListTasks(context.Context, *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (h *messageEndpoint) CancelTask(ctx context.Context, req *a2a.CancelTaskRequest) (*a2a.Task, error) {
	if req == nil || req.ID == "" || req.Tenant != "" {
		return nil, a2a.ErrInvalidParams
	}
	route, err := h.service.ResolveA2ATask(ctx, ingress.Principal(ctx), h.capabilityID, string(req.ID))
	if err != nil {
		return nil, publicError(err)
	}
	return h.taskUnary(ctx, route, req.ID, methodCancelTask, &a2a.CancelTaskRequest{ID: a2a.TaskID(route.UpstreamID)}, nil)
}

func (*messageEndpoint) SubscribeToTask(context.Context, *a2a.SubscribeToTaskRequest) iter.Seq2[a2a.Event, error] {
	return unsupportedStream
}

func (*messageEndpoint) SendStreamingMessage(context.Context, *a2a.SendMessageRequest) iter.Seq2[a2a.Event, error] {
	return unsupportedStream
}

func unsupportedStream(yield func(a2a.Event, error) bool) { yield(nil, a2a.ErrUnsupportedOperation) }

func (*messageEndpoint) GetTaskPushConfig(context.Context, *a2a.GetTaskPushConfigRequest) (*a2a.PushConfig, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (*messageEndpoint) ListTaskPushConfigs(context.Context, *a2a.ListTaskPushConfigRequest) (*a2a.ListTaskPushConfigResponse, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (*messageEndpoint) CreateTaskPushConfig(context.Context, *a2a.PushConfig) (*a2a.PushConfig, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (*messageEndpoint) DeleteTaskPushConfig(context.Context, *a2a.DeleteTaskPushConfigRequest) error {
	return a2a.ErrUnsupportedOperation
}

func (*messageEndpoint) GetExtendedAgentCard(context.Context, *a2a.GetExtendedAgentCardRequest) (*a2a.AgentCard, error) {
	return nil, a2a.ErrUnsupportedOperation
}
