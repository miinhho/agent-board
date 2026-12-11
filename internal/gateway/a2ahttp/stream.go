package a2ahttp

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"iter"
	"mime"
	"net/http"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/ingress"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type streamAdmissionKey struct{}
type streamAdmission func(context.Context) error

// WithStreamAdmission installs the ingress admission check for provider dispatch
// and subsequent events. It does not replace Gateway's grant or task checks.
func WithStreamAdmission(ctx context.Context, check func(context.Context) error) context.Context {
	return context.WithValue(ctx, streamAdmissionKey{}, streamAdmission(check))
}

func (check streamAdmission) authorize(ctx context.Context) error {
	if check == nil {
		return nil
	}
	err := check(ctx)
	switch {
	case errors.Is(err, gateway.ErrForbidden):
		return a2a.ErrTaskNotFound
	case err != nil:
		return admissionUnavailable()
	default:
		return nil
	}
}

func admissionUnavailable() error {
	return a2a.NewError(a2a.ErrInternalError, "Access admission unavailable").
		WithErrorInfoMeta(map[string]string{"agentBoardAccess": "unavailable"})
}

// Use the unary wire types here too: SDK decoding would round structured numbers.
type wireEvent struct {
	Task         *wireTask
	Message      *wireMessage
	StatusUpdate *struct {
		a2a.TaskStatusUpdateEvent
		Status struct {
			a2a.TaskStatus
			State   *a2a.TaskState `json:"state"`
			Message *wireMessage   `json:"message"`
		} `json:"status"`
	}
	ArtifactUpdate *struct {
		a2a.TaskArtifactUpdateEvent
		Artifact *wireArtifact `json:"artifact"`
	}
}

func (w *wireEvent) event() (a2a.Event, error) {
	var ev a2a.Event
	if w.Task != nil {
		t, err := w.Task.task()
		if err != nil {
			return nil, err
		}
		ev = t
	}
	if w.Message != nil {
		if ev != nil {
			return nil, a2a.ErrInternalError
		}
		ev = w.Message.message()
	}
	if s := w.StatusUpdate; s != nil {
		if ev != nil || s.Status.State == nil {
			return nil, a2a.ErrInternalError
		}
		s.TaskStatusUpdateEvent.Status = s.Status.TaskStatus
		s.TaskStatusUpdateEvent.Status.State = *s.Status.State
		s.TaskStatusUpdateEvent.Status.Message = s.Status.Message.message()
		ev = &s.TaskStatusUpdateEvent
	}
	if a := w.ArtifactUpdate; a != nil {
		if ev != nil || a.Artifact == nil {
			return nil, a2a.ErrInternalError
		}
		a.Artifact.Artifact.Parts = a2a.ContentParts(a.Artifact.Parts)
		a.TaskArtifactUpdateEvent.Artifact = &a.Artifact.Artifact
		ev = &a.TaskArtifactUpdateEvent
	}
	if ev == nil {
		return nil, a2a.ErrInternalError
	}
	return ev, nil
}

func (h *messageEndpoint) SendStreamingMessage(ctx context.Context, req *a2a.SendMessageRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		out, s, err := h.prepareSend(ctx, req)
		if err != nil {
			yield(nil, err)
			return
		}
		h.stream(ctx, s, "SendStreamingMessage", out, yield)
	}
}
func (h *messageEndpoint) SubscribeToTask(ctx context.Context, req *a2a.SubscribeToTaskRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		if req == nil {
			yield(nil, a2a.ErrInvalidParams)
			return
		}
		s, err := h.taskScope(ctx, req.Tenant, req.ID)
		if err != nil {
			yield(nil, err)
			return
		}
		h.stream(ctx, s, "SubscribeToTask", &a2a.SubscribeToTaskRequest{ID: a2a.TaskID(s.route.UpstreamID)}, yield)
	}
}

// dispatchCheck captures only the authority check and exact local selection.
// The HTTP request itself receives a sanitized context.
func (h *messageEndpoint) dispatchCheck(ctx context.Context, scope taskScope) func(context.Context) error {
	admit := gateway.DispatchAdmissionFrom(ctx)
	if admit == nil {
		return nil
	}
	p := ingress.Principal(ctx)
	fence, _ := ctx.Value(verificationKey{}).(verificationFence)
	return func(ctx context.Context) error {
		if err := authorizeDispatch(ctx, admit, fence.v != nil); err != nil {
			return err
		}
		return h.currentSelection(ctx, p, scope, fence)
	}
}

func authorizeDispatch(ctx context.Context, admit gateway.DispatchAdmission, requireOperator bool) error {
	err := admit(ctx, requireOperator)
	if errors.Is(err, gateway.ErrForbidden) {
		return gateway.ErrNotFound
	}
	return err
}

// currentSelection rejects changes instead of redirecting a prepared
// request or an event to a different provider or task.
func (h *messageEndpoint) currentSelection(ctx context.Context, p identity.Actor, scope taskScope, fence verificationFence) error {
	var current gateway.A2ATaskRoute
	if scope.id == "" {
		target, err := h.service.ResolveA2A(ctx, p, h.capabilityID)
		if err != nil {
			return err
		}
		current.Endpoint, current.RegistryUpstreamID = target.Endpoint, target.UpstreamID
	} else {
		var err error
		current, err = h.service.ResolveA2ATask(ctx, p, h.capabilityID, string(scope.id))
		if err != nil {
			return err
		}
	}
	if err := fence.check(current); err != nil {
		return err
	}
	if current != scope.route {
		return gateway.ErrNotFound
	}
	return nil
}

func (h *messageEndpoint) stream(ctx context.Context, s taskScope, method string, params any, yield func(a2a.Event, error) bool) {
	check, _ := ctx.Value(streamAdmissionKey{}).(streamAdmission)
	admit := gateway.DispatchAdmissionFrom(ctx)
	beforeSend := h.dispatchCheck(ctx, s)
	p := ingress.Principal(ctx)
	fence, _ := ctx.Value(verificationKey{}).(verificationFence)
	if beforeSend == nil {
		if err := check.authorize(ctx); err != nil {
			yield(nil, err)
			return
		}
	}
	supported, _, err := h.service.A2AFeatures(ctx, p, h.capabilityID, s.route.Endpoint)
	if err != nil {
		yield(nil, publicError(err))
		return
	}
	if !supported {
		yield(nil, a2a.ErrUnsupportedOperation)
		return
	}
	if beforeSend == nil && check != nil {
		if err := h.currentSelection(ctx, p, s, fence); err != nil {
			yield(nil, publicError(err))
			return
		}
	}
	upstream, cancel := context.WithCancel(upstreamhttp.StreamContext(ctx))
	defer cancel()
	client := *h.upstream
	timeout := client.Timeout
	client.Timeout = 0
	var startup *time.Timer
	start := func(ctx context.Context) error {
		if beforeSend != nil {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			if err := beforeSend(ctx); err != nil {
				return err
			}
		}
		startup = time.AfterFunc(timeout, cancel)
		return nil
	}
	resp, id, err := requestRPC(upstream, &client, s.route.Endpoint, method, params, "text/event-stream", start)
	if startup != nil {
		defer startup.Stop()
	}
	if err != nil {
		yield(nil, publicError(err))
		return
	}
	defer func() { _ = resp.Body.Close() }()
	media, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if media != "text/event-stream" || resp.StatusCode != http.StatusOK {
		err = a2a.ErrInternalError
		if media == "application/json" {
			if b, e := boundedBody(resp.Body); e == nil {
				_, e = decodeReply[wireEvent](b, id, resp.StatusCode)
				if e != nil {
					err = e
				}
			}
		}
		yield(nil, publicError(err))
		return
	}
	first := true
	var state a2a.TaskState
	for data, err := range eventData(resp.Body) {
		if err != nil {
			yield(nil, a2a.ErrInternalError)
			return
		}
		var admissionErr error
		if admit != nil {
			if err := authorizeDispatch(ctx, admit, fence.v != nil); err != nil {
				admissionErr = publicError(err)
			}
		} else {
			admissionErr = check.authorize(ctx)
		}
		if admissionErr != nil {
			cancel()
			yield(nil, admissionErr)
			return
		}
		w, err := decodeReply[wireEvent](data, id, resp.StatusCode)
		if err != nil {
			yield(nil, publicError(err))
			return
		}
		ev, err := w.event()
		if err != nil {
			yield(nil, a2a.ErrInternalError)
			return
		}
		if admit != nil || check != nil {
			if err := h.currentSelection(ctx, p, s, fence); err != nil {
				cancel()
				yield(nil, publicError(err))
				return
			}
		} else if s.id != "" {
			if _, err = h.taskScope(ctx, "", s.id); err != nil {
				yield(nil, err)
				return
			}
		}
		// Once a terminal status is sent, the only remaining event allowed is
		// the provider's final snapshot of that same state and task.
		if state.Terminal() {
			t, ok := ev.(*a2a.Task)
			if !ok || t.Status.State != state {
				yield(nil, a2a.ErrInternalError)
				return
			}
		}
		done := false
		var unbound *a2a.Task
		switch v := ev.(type) {
		case *a2a.Task:
			switch {
			case !first && !v.Status.State.Terminal() && !interrupted(v.Status.State), s.id == "" && v.ID == "":
				err = a2a.ErrInternalError
			case s.id == "":
				unbound = v
			default:
				err = h.mapTask(ctx, &s, v)
			}
			state = v.Status.State
			done = state.Terminal() || (!first && interrupted(state))
		case *a2a.Message:
			if !first || method == "SubscribeToTask" {
				err = a2a.ErrInternalError
			} else {
				err = s.projectMessage(v)
			}
			done = true
		default:
			if first {
				err = a2a.ErrInternalError
			} else {
				err = projectUpdate(s, ev)
			}
			if u, ok := ev.(*a2a.TaskStatusUpdateEvent); ok {
				state = u.Status.State
				if state.Terminal() {
					snapshot := time.AfterFunc(timeout, cancel)
					defer snapshot.Stop()
				}
			}
		}
		if err != nil {
			yield(nil, err)
			return
		}
		if first {
			if !startup.Stop() {
				yield(nil, a2a.ErrInternalError)
				return
			}
			first = false
		}
		// A valid initial event ends upstream startup, even if writing the
		// owner-scoped task binding takes longer than the startup allowance.
		if unbound != nil {
			if err := h.mapTask(ctx, &s, unbound); err != nil {
				yield(nil, err)
				return
			}
		}
		if !yield(ev, nil) || done {
			return
		}
	}
	if !state.Terminal() && !interrupted(state) && ctx.Err() == nil {
		yield(nil, a2a.ErrInternalError)
	}
}

// SSE fields can span lines. Limit the assembled event as well as each line.
func eventData(r io.Reader) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		scanner := bufio.NewScanner(r)
		scanner.Buffer(nil, maxReplyBytes+1)
		skipLF := false
		scanner.Split(func(b []byte, eof bool) (int, []byte, error) {
			offset := 0
			if skipLF && len(b) > 0 {
				skipLF = false
				if b[0] == '\n' {
					offset++
					b = b[1:]
				}
			}
			if i := bytes.IndexAny(b, "\r\n"); i >= 0 {
				skipLF = b[i] == '\r'
				return offset + i + 1, b[:i], nil
			}
			if eof && len(b) > 0 {
				return offset + len(b), b, nil
			}
			return offset, nil, nil
		})
		var data bytes.Buffer
		first := true
		for scanner.Scan() {
			line := scanner.Bytes()
			if first {
				line = bytes.TrimPrefix(line, []byte("\xef\xbb\xbf"))
				first = false
			}
			if len(line) == 0 {
				if data.Len() > 0 && !yield(data.Bytes(), nil) {
					return
				}
				data.Reset()
				continue
			}
			field, value, _ := bytes.Cut(line, []byte(":"))
			if !bytes.Equal(field, []byte("data")) {
				continue
			}
			value = bytes.TrimPrefix(value, []byte(" "))
			if data.Len()+len(value)+1 > maxReplyBytes {
				yield(nil, errors.New("A2A event exceeds limit"))
				return
			}
			data.Write(value)
			data.WriteByte('\n')
		}
		if err := scanner.Err(); err != nil {
			yield(nil, err)
			return
		}
		if data.Len() != 0 {
			yield(nil, io.ErrUnexpectedEOF)
		}
	}
}
