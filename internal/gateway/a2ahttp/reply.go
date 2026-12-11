package a2ahttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
)

const (
	methodSendMessage = "SendMessage"
	methodGetTask     = "GetTask"
	methodCancelTask  = "CancelTask"
	maxReplyBytes     = 4 << 20
)

// The SDK's unary client rounds structured numbers before returning a2a.Data.
func callUnary[T any](ctx context.Context, client *http.Client, endpoint, method string, params any, beforeSend func(context.Context) error) (*T, error) {
	ctx, cancel := upstreamhttp.Context(ctx)
	defer cancel()
	resp, id, err := requestRPC(ctx, client, endpoint, method, params, "application/json", beforeSend)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.ContentLength > maxReplyBytes {
		return nil, errors.New("A2A reply exceeds byte limit")
	}
	body, err := boundedBody(resp.Body)
	if err != nil {
		return nil, err
	}
	return decodeReply[T](body, id, resp.StatusCode)
}

func requestRPC(ctx context.Context, client *http.Client, endpoint, method string, params any, accept string, beforeSend func(context.Context) error) (*http.Response, string, error) {
	id := a2a.NewMessageID()
	payload, err := json.Marshal(struct {
		JSONRPC string `json:"jsonrpc"`
		ID      string `json:"id"`
		Method  string `json:"method"`
		Params  any    `json:"params"`
	}{"2.0", id, method, params})
	if err != nil {
		return nil, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", accept)
	req.Header.Set("A2A-Version", string(a2a.Version))
	if beforeSend != nil {
		if err := beforeSend(ctx); err != nil {
			return nil, "", err
		}
	}
	resp, err := client.Do(req)
	return resp, id, err
}

func boundedBody(r io.Reader) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r, maxReplyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxReplyBytes {
		return nil, errors.New("A2A reply exceeds byte limit")
	}
	return body, nil
}

func decodeReply[T any](body []byte, id string, status int) (*T, error) {
	var reply struct {
		JSONRPC string
		ID      string
		Error   *struct{ Code int }
		Result  *T
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&reply); err != nil {
		return nil, err
	}
	if len(bytes.Trim(body[dec.InputOffset():], " \t\r\n")) != 0 {
		return nil, errors.New("unexpected data after A2A reply")
	}
	if reply.JSONRPC != "2.0" || reply.ID != id {
		return nil, errors.New("invalid A2A reply")
	}
	if reply.Error != nil {
		if reply.Result != nil {
			return nil, errors.New("A2A reply contains both result and error")
		}
		switch reply.Error.Code {
		case -32602:
			return nil, a2a.ErrInvalidParams
		case -32001:
			return nil, a2a.ErrTaskNotFound
		case -32002:
			return nil, a2a.ErrTaskNotCancelable
		case -32003:
			return nil, a2a.ErrPushNotificationNotSupported
		case -32004:
			return nil, a2a.ErrUnsupportedOperation
		case -32005:
			return nil, a2a.ErrUnsupportedContentType
		default:
			return nil, errors.New("unsuccessful A2A reply")
		}
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("unexpected A2A HTTP status %d", status)
	}
	if reply.Result == nil {
		return nil, errors.New("A2A reply is missing a result")
	}
	return reply.Result, nil
}

func (h *messageEndpoint) sendUnary(ctx context.Context, scope taskScope, params *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	type result struct {
		Message        *wireMessage
		Task           *wireTask
		StatusUpdate   *json.RawMessage
		ArtifactUpdate *json.RawMessage
	}
	r, err := callUnary[result](ctx, h.upstream, scope.route.Endpoint, methodSendMessage, params, h.dispatchCheck(ctx, scope))
	if err != nil {
		return nil, err
	}
	switch {
	case r.StatusUpdate != nil || r.ArtifactUpdate != nil || (r.Message == nil) == (r.Task == nil):
		return nil, errors.New("A2A reply must contain exactly one message or task")
	case r.Message != nil:
		return r.Message.message(), nil
	default:
		return r.Task.task()
	}
}

func (h *messageEndpoint) taskUnary(ctx context.Context, scope taskScope, method string, params any) (*a2a.Task, error) {
	wire, err := callUnary[wireTask](ctx, h.upstream, scope.route.Endpoint, method, params, h.dispatchCheck(ctx, scope))
	if err != nil {
		return nil, publicError(err)
	}
	task, err := wire.task()
	if err != nil || !matchesTask(task, scope.route) {
		return nil, a2a.ErrInternalError
	}
	projectTask(task, scope.id, scope.history)
	return task, nil
}

func matchesTask(task *a2a.Task, route gateway.A2ATaskRoute) bool {
	return string(task.ID) == route.UpstreamID && task.ContextID == route.ContextID
}

func projectTask(task *a2a.Task, id a2a.TaskID, historyLength *int) {
	upstreamID := task.ID
	task.ID = id
	if historyLength != nil && len(task.History) > *historyLength {
		task.History = task.History[len(task.History)-*historyLength:]
	}
	projectReplyMessage(task.Status.Message, upstreamID, id, task.ContextID)
	for _, message := range task.History {
		projectReplyMessage(message, upstreamID, id, task.ContextID)
	}
}

func projectReplyMessage(message *a2a.Message, upstreamID, id a2a.TaskID, contextID string) {
	if message == nil {
		return
	}
	switch {
	case upstreamID != "" && message.TaskID == upstreamID:
		message.TaskID = id
		if contextID != "" {
			message.ContextID = contextID
		}
	default:
		message.TaskID = ""
	}
	refs := message.ReferenceTasks[:0]
	for _, ref := range message.ReferenceTasks {
		if upstreamID != "" && ref == upstreamID {
			refs = append(refs, id)
		}
	}
	message.ReferenceTasks = refs
}

type wirePart struct {
	Text      *a2a.Text
	Raw       *a2a.Raw
	URL       *a2a.URL
	Data      json.RawMessage
	Filename  string
	MediaType string
	Metadata  map[string]any
}

type exactParts a2a.ContentParts

func (p *exactParts) UnmarshalJSON(raw []byte) error {
	var wire []*wirePart
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&wire); err != nil {
		return err
	}
	if wire == nil {
		*p = nil
		return nil
	}
	parts := make(exactParts, 0, len(wire))
	for _, part := range wire {
		if part == nil {
			return errors.New("null A2A part")
		}
		var content a2a.PartContent
		n := 0
		if part.Text != nil {
			content = *part.Text
			n++
		}
		if part.Raw != nil {
			content = *part.Raw
			n++
		}
		if part.URL != nil && *part.URL != "" {
			content = *part.URL
			n++
		}
		if len(part.Data) != 0 && (n == 0 || string(part.Data) != "null") {
			var value any
			dec := json.NewDecoder(bytes.NewReader(part.Data))
			dec.UseNumber()
			if err := dec.Decode(&value); err != nil {
				return err
			}
			content = a2a.Data{Value: value}
			n++
		}
		if n != 1 {
			return errors.New("A2A part must contain exactly one of text, raw, url, or data")
		}
		parts = append(parts, &a2a.Part{Content: content, Filename: part.Filename, MediaType: part.MediaType, Metadata: part.Metadata})
	}
	*p = parts
	return nil
}

type wireMessage struct {
	a2a.Message
	Parts exactParts `json:"parts"`
}

func (m *wireMessage) UnmarshalJSON(b []byte) error {
	type plain wireMessage
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode((*plain)(m)); err != nil {
		return err
	}
	if m.ID == "" || (m.Role != a2a.MessageRoleAgent && m.Role != a2a.MessageRoleUser) || len(m.Parts) == 0 {
		return errors.New("A2A message requires a messageId, a sender role and content parts")
	}
	if m.Role == a2a.MessageRoleAgent && m.ContextID == "" {
		return errors.New("A2A agent message requires a contextId")
	}
	return nil
}

func (m *wireMessage) message() *a2a.Message {
	if m == nil {
		return nil
	}
	m.Message.Parts = a2a.ContentParts(m.Parts)
	return &m.Message
}

type wireArtifact struct {
	a2a.Artifact
	Parts exactParts `json:"parts"`
}

type wireTask struct {
	a2a.Task
	History   []*wireMessage  `json:"history"`
	Artifacts []*wireArtifact `json:"artifacts"`
	Status    struct {
		a2a.TaskStatus
		State   *a2a.TaskState `json:"state"`
		Message *wireMessage   `json:"message"`
	} `json:"status"`
}

func (t *wireTask) task() (*a2a.Task, error) {
	if t.Status.State == nil {
		return nil, errors.New("A2A task reply is missing a status state")
	}
	t.Task.Status = t.Status.TaskStatus
	t.Task.Status.State = *t.Status.State
	t.Task.Status.Message = t.Status.Message.message()
	if len(t.History) != 0 {
		t.Task.History = make([]*a2a.Message, len(t.History))
		for i, m := range t.History {
			if m == nil {
				return nil, errors.New("null message in task history")
			}
			t.Task.History[i] = m.message()
		}
	}
	if len(t.Artifacts) != 0 {
		t.Task.Artifacts = make([]*a2a.Artifact, len(t.Artifacts))
		for i, a := range t.Artifacts {
			if a != nil {
				a.Artifact.Parts = a2a.ContentParts(a.Parts)
				t.Task.Artifacts[i] = &a.Artifact
			}
		}
	}
	return &t.Task, nil
}
