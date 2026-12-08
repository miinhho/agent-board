// Package a2ahttp exposes scoped, unary A2A SendMessage over JSON-RPC/HTTP.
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
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/ingress"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

// MessageHandler accepts a verified actor and the fixed capability ID, not a
// destination or identity supplied by the A2A message.
type MessageHandler interface {
	SendMessage(context.Context, identity.Principal, string, *a2a.SendMessageRequest) (a2a.SendMessageResult, error)
}

type MessageHandlerFunc func(context.Context, identity.Principal, string, *a2a.SendMessageRequest) (a2a.SendMessageResult, error)

func (f MessageHandlerFunc) SendMessage(ctx context.Context, p identity.Principal, capabilityID string, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	return f(ctx, p, capabilityID, req)
}

// NewHandler binds one capability ID. The HTTP request must have a verified
// principal and permission to invoke that capability before dispatch.
func NewHandler(svc *gateway.Service, capabilityID string, resolve gateway.PrincipalResolver, handler MessageHandler) (http.Handler, error) {
	if err := gateway.ValidateID(capabilityID); err != nil {
		return nil, err
	}
	if resolve == nil || handler == nil {
		return nil, fmt.Errorf("%w: A2A ingress requires a principal resolver and message handler", gateway.ErrInvalid)
	}
	transport := a2asrv.NewJSONRPCHandler(&messageEndpoint{capabilityID: capabilityID, handler: handler})
	return ingress.Authenticate(resolve, func(ctx context.Context, p identity.Principal) error {
		_, err := svc.ResolveA2A(ctx, p, capabilityID)
		return err
	}, captureMessageData(transport)), nil
}

type Forwarder struct {
	service *gateway.Service
	factory *a2aclient.Factory
}

func NewForwarder(svc *gateway.Service) *Forwarder {
	return &Forwarder{service: svc, factory: a2aclient.NewFactory(
		a2aclient.WithDefaultsDisabled(), a2aclient.WithJSONRPCTransport(upstreamhttp.Client),
	)}
}

func (f *Forwarder) SendMessage(ctx context.Context, p identity.Principal, capabilityID string, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	endpoint, err := f.service.ResolveA2A(ctx, p, capabilityID)
	if err != nil {
		return nil, err
	}
	req, err = projectMessage(req)
	if err != nil {
		return nil, err
	}
	// An upstream may deduplicate by message ID. Keep retries scoped to the
	// same actor and capability, even when the endpoint is shared.
	h := sha256.New()
	for _, field := range []string{p.TenantID, string(p.Kind), p.SubjectID, capabilityID, req.Message.ID} {
		h.Write([]byte(field))
		h.Write([]byte{0})
	}
	message := *req.Message
	message.ID = hex.EncodeToString(h.Sum(nil))
	out := *req
	out.Message = &message

	ctx, cancel := upstreamhttp.Context(ctx)
	defer cancel()
	client, err := f.factory.CreateFromEndpoints(ctx, []*a2a.AgentInterface{a2a.NewAgentInterface(endpoint, a2a.TransportProtocolJSONRPC)})
	if err != nil {
		return nil, fmt.Errorf("%w: connect to A2A upstream: %w", gateway.ErrUpstream, err)
	}
	defer func() { _ = client.Destroy() }()
	result, err := client.SendMessage(ctx, &out)
	if err != nil {
		return nil, fmt.Errorf("%w: send to A2A upstream: %w", gateway.ErrUpstream, err)
	}
	return result, nil
}

func projectMessage(req *a2a.SendMessageRequest) (*a2a.SendMessageRequest, error) {
	if req == nil || req.Message == nil || req.Tenant != "" {
		return nil, fmt.Errorf("%w: expected a message without a tenant selector", gateway.ErrInvalid)
	}
	message := req.Message
	if err := gateway.ValidateID(message.ID); err != nil {
		return nil, err
	}
	if message.Role != a2a.MessageRoleUser || len(message.Parts) == 0 || message.TaskID != "" || message.ContextID != "" || len(message.ReferenceTasks) != 0 {
		return nil, fmt.Errorf("%w: expected a new user-role message with content", gateway.ErrInvalid)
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

// The SDK validates the part structure but decodes data numbers as float64.
// Read the original data values before dispatch so forwarding cannot round them.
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
	handler      MessageHandler
}

func (h *messageEndpoint) SendMessage(ctx context.Context, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	req, err := projectMessage(req)
	if err != nil {
		return nil, a2a.ErrInvalidParams
	}
	if err := restoreDataNumbers(ctx, req.Message.Parts); err != nil {
		return nil, a2a.ErrInvalidParams
	}
	result, err := h.handler.SendMessage(ctx, ingress.Principal(ctx), h.capabilityID, req)
	switch {
	case err == nil && result != nil:
		return result, nil
	case errors.Is(err, gateway.ErrInvalid), errors.Is(err, a2a.ErrInvalidParams):
		return nil, a2a.ErrInvalidParams
	case errors.Is(err, a2a.ErrUnsupportedOperation):
		return nil, a2a.ErrUnsupportedOperation
	default:
		return nil, a2a.ErrInternalError
	}
}

func (*messageEndpoint) GetTask(context.Context, *a2a.GetTaskRequest) (*a2a.Task, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (*messageEndpoint) ListTasks(context.Context, *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (*messageEndpoint) CancelTask(context.Context, *a2a.CancelTaskRequest) (*a2a.Task, error) {
	return nil, a2a.ErrUnsupportedOperation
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
