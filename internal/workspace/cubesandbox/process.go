package cubesandbox

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/miinhho/agent-board/internal/workspace"
)

// The Cube Go SDK runs a shell and accumulates the entire output. Use the
// published envd Process service instead: literal argv, bounded messages,
// tagged processes and explicit terminal events.
type processSpec struct {
	Cmd  string            `json:"cmd"`
	Args []string          `json:"args,omitempty"`
	Envs map[string]string `json:"envs,omitempty"`
}
type startRequest struct {
	Process processSpec `json:"process"`
	Tag     string      `json:"tag"`
	Stdin   bool        `json:"stdin"`
}
type selector struct {
	Tag string `json:"tag"`
}
type controlRequest struct {
	Process selector `json:"process"`
	Signal  int      `json:"signal,omitempty"`
}
type eventResponse struct {
	Event struct {
		Start *struct {
			PID uint32 `json:"pid"`
		} `json:"start"`
		Data *struct {
			Stdout []byte `json:"stdout"`
			Stderr []byte `json:"stderr"`
		} `json:"data"`
		End *struct {
			ExitCode *int32 `json:"exitCode"`
			Exited   bool   `json:"exited"`
			Status   string `json:"status"`
			Error    string `json:"error"`
		} `json:"end"`
		Keepalive *struct{} `json:"keepalive"`
	} `json:"event"`
}

type jsonCodec struct {
	budget   int
	bounded  bool
	overflow bool
}

func (*jsonCodec) Name() string                  { return "json" }
func (*jsonCodec) Marshal(v any) ([]byte, error) { return json.Marshal(v) }
func (c *jsonCodec) Unmarshal(raw []byte, v any) error {
	if c.bounded {
		if len(raw) > c.budget {
			c.overflow = true
			return workspace.ErrCommandOutputOverflow
		}
		c.budget -= len(raw)
	}
	return json.Unmarshal(raw, v)
}

type guest struct {
	p         *Provider
	host, url string
	binding   binding
}

func (p *Provider) guest(raw string) (*guest, error) {
	b, err := decodeBinding(raw)
	if err != nil {
		return nil, err
	}
	if b.Token == "" {
		return nil, errors.New("CubeSandbox private traffic credential is unavailable")
	}
	host := "49983-" + b.ID + "." + p.cfg.Domain
	base := p.cfg.ProxyURL
	if base == "" {
		base = "https://" + host
	}
	return &guest{p: p, host: host, url: base + "/process.Process/", binding: b}, nil
}
func (g *guest) Do(req *http.Request) (*http.Response, error) {
	req.Host = g.host
	req.SetBasicAuth("user", "")
	req.Header.Set("e2b-traffic-access-token", g.binding.Token)
	if g.binding.Envd != "" {
		req.Header.Set("X-Access-Token", g.binding.Envd)
	}
	return g.p.http.Do(req)
}

type capture struct {
	bytes     []byte
	remaining int
}

func observe[Req any](ctx context.Context, g *guest, method string, req *Req, started func(uint32) error, output *capture) (int, error) {
	codec := &jsonCodec{}
	maxFrame := 1 << 20
	if output != nil {
		codec.bounded = true
		codec.budget = 16*output.remaining + 64*1024
		maxFrame = min(maxFrame, codec.budget)
	}
	client := connect.NewClient[Req, eventResponse](g, g.url+method, connect.WithCodec(codec), connect.WithReadMaxBytes(maxFrame), connect.WithAcceptCompression("gzip", nil, nil))
	stream, err := client.CallServerStream(ctx, connect.NewRequest(req))
	if err != nil {
		return 0, err
	}
	defer func() { _ = stream.Close() }()
	var seenStart, seenEnd bool
	var code int
	for stream.Receive() {
		e := &stream.Msg().Event
		switch {
		case seenEnd:
			return 0, errors.New("unexpected envd event after process exit")
		case e.Start != nil:
			if seenStart || e.Start.PID == 0 {
				return 0, errors.New("invalid envd process start")
			}
			seenStart = true
			if started != nil {
				if err := started(e.Start.PID); err != nil {
					return 0, err
				}
			}
		case e.Keepalive != nil:
			continue
		case !seenStart:
			return 0, errors.New("envd did not identify the process before output or exit")
		case e.Data != nil:
			if output != nil {
				n := len(e.Data.Stdout) + len(e.Data.Stderr)
				if n > output.remaining {
					return 0, workspace.ErrCommandOutputOverflow
				}
				output.remaining -= n
				output.bytes = append(output.bytes, e.Data.Stdout...)
			}
		case e.End != nil:
			switch {
			case e.End.ExitCode != nil:
				code = int(*e.End.ExitCode)
			case e.End.Exited && e.End.Status == "exit status 0" && e.End.Error == "":
				code = 0
			case strings.HasPrefix(e.End.Status, "signal: "):
				code = -1
			default:
				return 0, errors.New("envd end event did not report an exit status")
			}
			seenEnd = true
		default:
			return 0, errors.New("unknown envd process event")
		}
	}
	if err := stream.Err(); err != nil {
		if output != nil && (codec.overflow || connect.CodeOf(err) == connect.CodeResourceExhausted) {
			return 0, workspace.ErrCommandOutputOverflow
		}
		return 0, err
	}
	if !seenEnd {
		return 0, errors.New("envd stream closed without a process exit")
	}
	return code, nil
}
func (p *Provider) run(ctx context.Context, id string, command workspace.Command, started func(string) error, output *capture) (int, error) {
	g, err := p.guest(id)
	if err != nil {
		return 0, err
	}
	if len(command.Argv) == 0 {
		return 0, workspace.ErrInvalidArgument
	}
	tag := rand.Text()
	req := startRequest{Process: processSpec{Cmd: command.Argv[0], Args: command.Argv[1:], Envs: command.Env}, Tag: tag}
	return observe(ctx, g, "Start", &req, func(pid uint32) error {
		if started == nil {
			return nil
		}
		return started(tag + ":" + strconv.FormatUint(uint64(pid), 10))
	}, output)
}
func (p *Provider) Run(ctx context.Context, id string, command workspace.Command) (workspace.RunResult, error) {
	return p.RunAttempt(ctx, id, command, nil)
}
func (p *Provider) RunAttempt(ctx context.Context, id string, command workspace.Command, started func(string) error) (workspace.RunResult, error) {
	code, err := p.run(ctx, id, command, started, nil)
	var rpcErr *connect.Error
	if errors.As(err, &rpcErr) && ctx.Err() == nil {
		// A data-plane 404 can mean an unknown method, not a missing VM.
		// Only the lifecycle API can classify a missing Workspace runtime.
		if _, lookup := p.Get(ctx, id); errors.Is(lookup, workspace.ErrNotFound) {
			err = workspace.ErrNotFound
		}
	}
	return workspace.RunResult{ExitCode: code}, err
}
func (p *Provider) RunApproved(ctx context.Context, id string, argv []string, limit int) ([]byte, error) {
	out := capture{remaining: limit}
	code, err := p.run(ctx, id, workspace.Command{Argv: argv}, nil, &out)
	if err != nil {
		return nil, err
	}
	if code != 0 {
		return nil, workspace.ErrCommandNonzeroExit
	}
	return out.bytes, nil
}

type processList struct {
	Processes []struct {
		PID uint32 `json:"pid"`
		Tag string `json:"tag"`
	} `json:"processes"`
}

var errNotListed = errors.New("original CubeSandbox process is not listed")

// envd 2026.16 can stop its tag scan at the first unrelated tagged process.
// Retry *only* when List contradicts that NotFound for the exact durable
// identity. Neither a missing entry nor a signal acknowledgment proves exit.
func (g *guest) withTag(ctx context.Context, tag string, pid uint32, call func() error) error {
	delay := 10 * time.Millisecond
	for {
		err := call()
		if err == nil || connect.CodeOf(err) != connect.CodeNotFound {
			return err
		}
		list := connect.NewClient[struct{}, processList](g, g.url+"List", connect.WithCodec(&jsonCodec{}), connect.WithReadMaxBytes(1<<20))
		resp, listErr := list.CallUnary(ctx, connect.NewRequest(&struct{}{}))
		if listErr != nil {
			return fmt.Errorf("list CubeSandbox processes: %w", listErr)
		}
		found := false
		for _, p := range resp.Msg.Processes {
			if p.PID == pid && p.Tag == tag {
				found = true
				break
			}
		}
		if !found {
			return errNotListed
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			delay = min(2*delay, 100*time.Millisecond)
		}
	}
}

func (g *guest) signalTagged(ctx context.Context, tag string, pid uint32) error {
	signal := controlRequest{Process: selector{Tag: tag}, Signal: 9}
	client := connect.NewClient[controlRequest, struct{}](g, g.url+"SendSignal", connect.WithCodec(&jsonCodec{}), connect.WithReadMaxBytes(4096))
	err := g.withTag(ctx, tag, pid, func() error {
		_, err := client.CallUnary(ctx, connect.NewRequest(&signal))
		return err
	})
	// An already attached process may have exited before the signal. Keep
	// reading the attached stream; only its terminal event can confirm this.
	if errors.Is(err, errNotListed) {
		return nil
	}
	return err
}

func (p *Provider) StopCommand(ctx context.Context, id, handle string) (bool, error) {
	tag, pidText, ok := strings.Cut(handle, ":")
	pid, err := strconv.ParseUint(pidText, 10, 32)
	if !ok || tag == "" || err != nil || pid == 0 {
		return false, errors.New("invalid CubeSandbox process handle")
	}
	g, err := p.guest(id)
	if err != nil {
		return false, err
	}
	req := controlRequest{Process: selector{Tag: tag}}
	// Subscribe before signaling: envd drops the process record after exit. It
	// may recycle PIDs, so always signal the private random tag, never a bare PID.
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	err = g.withTag(ctx, tag, uint32(pid), func() error {
		_, err := observe(ctx, g, "Connect", &req, func(attached uint32) error {
			if attached != uint32(pid) {
				return errors.New("envd attached to a different process")
			}
			return g.signalTagged(ctx, tag, attached)
		}, nil)
		return err
	})
	if err != nil {
		return false, err
	}
	return true, nil
}
