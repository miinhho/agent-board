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

func TestTagLookupUsesPositiveEvidenceBeforeRetry(t *testing.T) {
	for _, tc := range []struct {
		name, entries, code string
		found               bool
	}{
		{"false-negative", `[{"pid":20,"tag":"other"},{"pid":19,"tag":"unique"}]`, "not_found", true},
		{"pid-reused", `[{"pid":19,"tag":"other"},{"pid":20,"tag":"unique"}]`, "not_found", false},
		{"absent", `[]`, "not_found", false},
		{"unavailable", `[]`, "unavailable", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attaches, signals, lists atomic.Int32
			signaled := make(chan struct{})
			p, id := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/process.Process/Connect":
					w.Header().Set("Content-Type", "application/connect+json")
					if attaches.Add(1) == 1 {
						envelope(w, 2, `{"error":{"code":"`+tc.code+`","message":"lookup failed"}}`)
						return
					}
					if !tc.found {
						t.Error("retried attachment without matching evidence")
						envelope(w, 2, "{}")
						return
					}
					envelope(w, 0, `{"event":{"start":{"pid":19}}}`)
					w.(http.Flusher).Flush()
					select {
					case <-r.Context().Done():
						return
					case <-signaled:
					}
					envelope(w, 0, `{"event":{"end":{"exitCode":-1,"status":"signal: killed"}}}`)
					envelope(w, 2, "{}")
				case "/process.Process/List":
					lists.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"processes":`+tc.entries+`}`)
				case "/process.Process/SendSignal":
					var q controlRequest
					if json.NewDecoder(r.Body).Decode(&q) != nil || q.Process.Tag != "unique" || q.Signal != 9 {
						t.Error("signal did not select original tag")
					}
					w.Header().Set("Content-Type", "application/json")
					if signals.Add(1) == 1 {
						w.WriteHeader(http.StatusNotFound)
						_, _ = io.WriteString(w, `{"code":"not_found","message":"lookup failed"}`)
						return
					}
					close(signaled)
					_, _ = io.WriteString(w, `{}`)
				default:
					http.NotFound(w, r)
				}
			})
			start := time.Now()
			ok, err := p.StopCommand(t.Context(), id, "unique:19")
			if tc.found {
				if err != nil || !ok || lists.Load() != 2 || time.Since(start) < 20*time.Millisecond {
					t.Fatalf("stop=%t err=%v list checks=%d elapsed=%s", ok, err, lists.Load(), time.Since(start))
				}
			} else if ok || err == nil || attaches.Load() != 1 || signals.Load() != 0 || (lists.Load() > 0) != (tc.code == "not_found") {
				t.Fatalf("stop=%t err=%v attaches=%d lists=%d signals=%d", ok, err, attaches.Load(), lists.Load(), signals.Load())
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
