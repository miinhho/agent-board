package cubesandbox

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/workspace"
)

func envelope(w io.Writer, flag byte, body string) {
	var header [5]byte
	header[0] = flag
	binary.BigEndian.PutUint32(header[1:], uint32(len(body)))
	_, _ = w.Write(header[:])
	_, _ = io.WriteString(w, body)
}
func fixture(t *testing.T, handler http.HandlerFunc) (*Provider, string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "49983-machine-1.cube.app" || r.Header.Get("e2b-traffic-access-token") != "guest-only" || r.Header.Get("Authorization") == "Bearer control-only" {
			t.Error("misrouted or incorrectly authenticated data-plane request")
		}
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	p, err := New(Config{URL: server.URL, ProxyURL: server.URL, APIKey: "control-only"})
	if err != nil {
		t.Fatal(err)
	}
	return p, binding{ID: "machine-1", Token: "guest-only"}.opaque()
}
func TestStopNeedsEndFromExactTaggedProcess(t *testing.T) {
	for _, tc := range []struct {
		name              string
		pid               int
		end               string
		signal, confirmed bool
	}{
		{"reused-handle", 22, "", false, false},
		{"ack-only", 19, "", true, false},
		{"exit-after-ack", 19, `{"event":{"end":{"exitCode":-1,"status":"signal: killed"}}}`, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			signaled := make(chan struct{})
			var n atomic.Int32
			p, id := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/process.Process/Connect":
					payload, err := io.ReadAll(r.Body)
					if err != nil || len(payload) < 5 {
						t.Error("bad Connect frame")
						return
					}
					var q controlRequest
					if json.Unmarshal(payload[5:], &q) != nil || q.Process.Tag != "unique" {
						t.Error("observation did not select tag")
					}
					w.Header().Set("Content-Type", "application/connect+json")
					raw, _ := json.Marshal(map[string]any{"event": map[string]any{"start": map[string]int{"pid": tc.pid}}})
					envelope(w, 0, string(raw))
					w.(http.Flusher).Flush()
					if tc.signal {
						select {
						case <-signaled:
						case <-r.Context().Done():
							return
						case <-time.After(2 * time.Second):
							t.Error("no signal received")
							return
						}
					}
					if tc.end != "" {
						envelope(w, 0, tc.end)
					}
					envelope(w, 2, "{}")
				case "/process.Process/SendSignal":
					var q controlRequest
					if json.NewDecoder(r.Body).Decode(&q) != nil || q.Process.Tag != "unique" || q.Signal != 9 {
						t.Error("wrong signal target")
					}
					if n.Add(1) == 1 {
						close(signaled)
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, "{}")
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			})
			confirmed, err := p.StopCommand(t.Context(), id, "unique:19")
			if confirmed != tc.confirmed || (tc.confirmed && err != nil) || (n.Load() == 1) != tc.signal {
				t.Fatalf("confirmed=%t signaled=%d err=%v", confirmed, n.Load(), err)
			}
		})
	}
}

func TestMissingOrUnavailableStopTargetRemainsUnconfirmed(t *testing.T) {
	for _, code := range []string{"not_found", "unavailable"} {
		t.Run(code, func(t *testing.T) {
			var requests atomic.Int32
			p, id := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) != 1 || r.URL.Path != "/process.Process/Connect" {
					t.Error("retried or signaled without an exact attachment")
				}
				w.Header().Set("Content-Type", "application/connect+json")
				envelope(w, 2, `{"error":{"code":"`+code+`","message":"lookup failed"}}`)
			})
			if ok, err := p.StopCommand(t.Context(), id, "unique:19"); ok || err == nil {
				t.Fatalf("stop=%t err=%v", ok, err)
			}
		})
	}
}

func TestApprovedProcessOutputIsAtomic(t *testing.T) {
	for _, tc := range []struct {
		name, end string
		limit     int
		want      error
	}{
		{"zero", `{"event":{"end":{"status":"exit status 0","exited":true}}}`, 5, nil},
		{"nonzero", `{"event":{"end":{"exitCode":7,"exited":true,"status":"exit status 7"}}}`, 5, workspace.ErrCommandNonzeroExit},
		{"stderr-counts", `{"event":{"end":{"status":"exit status 0","exited":true}}}`, 4, workspace.ErrCommandOutputOverflow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, id := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/connect+json")
				envelope(w, 0, `{"event":{"start":{"pid":12}}}`)
				envelope(w, 0, `{"event":{"data":{"stdout":"e30="}}}`)
				envelope(w, 0, `{"event":{"data":{"stderr":"bG9n"}}}`)
				envelope(w, 0, tc.end)
				envelope(w, 2, "{}")
			})
			out, err := p.RunApproved(t.Context(), id, []string{"handler"}, tc.limit)
			if !errors.Is(err, tc.want) || (tc.want == nil && string(out) != "{}") || (tc.want != nil && out != nil) {
				t.Fatalf("out=%q err=%v", out, err)
			}
		})
	}
}
