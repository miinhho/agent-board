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
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
)

// The SDK's unary client decodes structured part data as float64. Decode the
// two unary reply shapes here so no value is rounded before reaching a2a.Data.
func sendUnary(ctx context.Context, endpoint string, params *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	id := a2a.NewMessageID()
	payload, err := json.Marshal(struct {
		JSONRPC string                  `json:"jsonrpc"`
		ID      string                  `json:"id"`
		Method  string                  `json:"method"`
		Params  *a2a.SendMessageRequest `json:"params"`
	}{"2.0", id, "SendMessage", params})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("A2A-Version", string(a2a.Version))
	resp, err := upstreamhttp.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected A2A HTTP status %d", resp.StatusCode)
	}

	var reply struct {
		JSONRPC string
		ID      string
		Error   *struct{ Code int }
		Result  struct {
			Message        *wireMessage
			Task           *wireTask
			StatusUpdate   *json.RawMessage
			ArtifactUpdate *json.RawMessage
		}
	}
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	if err := dec.Decode(&reply); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected data after A2A reply")
	}
	if reply.JSONRPC != "2.0" || reply.ID != id {
		return nil, errors.New("invalid A2A reply")
	}
	if reply.Error != nil {
		switch reply.Error.Code {
		case -32602:
			return nil, a2a.ErrInvalidParams
		case -32004:
			return nil, a2a.ErrUnsupportedOperation
		default:
			return nil, errors.New("unsuccessful A2A reply")
		}
	}
	r := reply.Result
	switch {
	case r.StatusUpdate != nil || r.ArtifactUpdate != nil || (r.Message == nil) == (r.Task == nil):
		return nil, errors.New("A2A reply must contain exactly one message or task")
	case r.Message != nil:
		return r.Message.message(), nil
	default:
		return r.Task.task(), nil
	}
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
			parts = append(parts, nil)
			continue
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
		Message *wireMessage `json:"message"`
	} `json:"status"`
}

func (t *wireTask) task() *a2a.Task {
	t.Task.Status = t.Status.TaskStatus
	t.Task.Status.Message = t.Status.Message.message()
	if len(t.History) != 0 {
		t.Task.History = make([]*a2a.Message, len(t.History))
		for i, m := range t.History {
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
	return &t.Task
}
