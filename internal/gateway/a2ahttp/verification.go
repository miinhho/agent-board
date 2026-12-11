package a2ahttp

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/ingress"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	verificationContentType = "application/vnd.agent-board.a2a-verification+json"
	verificationText        = "Agent Board route verification"
	maxVerificationBytes    = 4096
)

var (
	exactPath = regexp.MustCompile(`^/(?:[A-Za-z0-9._~-]+/)*[A-Za-z0-9._~-]+$`)
	probeID   = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$`)
)

// ExactVerificationPath allows only paths that Go and the console can send byte for byte.
func ExactVerificationPath(path string) bool {
	if !exactPath.MatchString(path) {
		return false
	}
	for segment := range strings.SplitSeq(path[1:], "/") {
		if segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

type Route struct {
	Namespace    string `json:"namespace"`
	CapabilityID string `json:"capability_id"`
}

type OperatorSettings struct {
	IndexPath string                     `json:"index_path"`
	Fixtures  map[string]FixtureSettings `json:"fixtures,omitempty"`
}

type FixtureSettings struct {
	UpstreamID string `json:"upstream_id"`
	Endpoint   string `json:"endpoint"`
}

func (s OperatorSettings) Verification(routes map[string]Route) *Verification {
	mounts := make(map[string]OperatorMount, len(routes))
	for path, route := range routes {
		fixture := s.Fixtures[path]
		mounts[path] = OperatorMount{
			Namespace: route.Namespace, CapabilityID: route.CapabilityID,
			Fixture: gateway.A2ATarget{UpstreamID: fixture.UpstreamID, Endpoint: fixture.Endpoint},
		}
	}
	return NewVerification(mounts)
}

type OperatorMount struct {
	Namespace, CapabilityID string
	Fixture                 gateway.A2ATarget
}

type OperatorRoute struct {
	Path         string `json:"path"`
	CapabilityID string `json:"capabilityId"`
	UpstreamID   string `json:"upstreamId,omitempty"`
	Version      string `json:"version"`
	Eligible     bool   `json:"eligible"`
	Tag          string `json:"tag"`
}

// Verification belongs to one serving listener. A rolling deployment must
// send the inspection and probe to the same generation or the tag won't match.
type Verification struct {
	key            [32]byte
	grantCursorKey [32]byte
	mounts         map[string]OperatorMount
}

func NewVerification(mounts map[string]OperatorMount) *Verification {
	v := &Verification{mounts: mounts}
	rand.Read(v.key[:])
	rand.Read(v.grantCursorKey[:])
	return v
}

func (v *Verification) tag(path string, mount OperatorMount, target gateway.A2ATarget) string {
	fields, _ := json.Marshal([]string{mount.Namespace, path, mount.CapabilityID, mount.Fixture.UpstreamID,
		mount.Fixture.Endpoint, target.UpstreamID, target.Endpoint})
	mac := hmac.New(sha256.New, v.key[:])
	mac.Write(fields)
	return hex.EncodeToString(mac.Sum(nil))
}

func (v *Verification) Index(ctx context.Context, svc *gateway.Service, actor identity.Actor) ([]OperatorRoute, error) {
	paths, ids := make([]string, 0), make([]string, 0)
	for path, mount := range v.mounts {
		if actor.Namespace == mount.Namespace {
			paths = append(paths, path)
			ids = append(ids, mount.CapabilityID)
		}
	}
	targets, err := svc.InspectA2ATargets(ctx, actor, ids)
	if err != nil {
		return nil, err
	}
	slices.Sort(paths)
	rows := make([]OperatorRoute, 0, len(paths))
	for _, path := range paths {
		mount := v.mounts[path]
		target := targets[mount.CapabilityID]
		rows = append(rows, OperatorRoute{Path: path, CapabilityID: mount.CapabilityID, UpstreamID: target.UpstreamID,
			Version: string(a2a.Version), Eligible: eligible(mount, target), Tag: v.tag(path, mount, target)})
	}
	return rows, nil
}

func eligible(mount OperatorMount, target gateway.A2ATarget) bool {
	return target.UpstreamID != "" && mount.Fixture == target
}

// RouteHandler binds the A2A protocol and any enabled verification and push
// policies. A nil verification serves the ordinary protocol directly.
func (v *Verification) RouteHandler(svc *gateway.Service, path, capabilityID string, resolve gateway.PrincipalResolver, transport http.RoundTripper, push *PushRelay) (http.Handler, error) {
	if v == nil {
		return mountedHandler(svc, capabilityID, resolve, transport, push, nil)
	}
	mount := v.mounts[path]
	return mountedHandler(svc, mount.CapabilityID, resolve, transport, push, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Content-Type") != verificationContentType {
				next.ServeHTTP(w, r)
				return
			}
			actor := ingress.Principal(r.Context())
			if svc.CheckA2AOperator(r.Context(), actor) != nil || actor.Namespace != mount.Namespace {
				http.NotFound(w, r)
				return
			}
			if r.Method != http.MethodPost || r.URL.EscapedPath() != path || !ExactVerificationPath(path) {
				http.Error(w, "invalid verification route", http.StatusBadRequest)
				return
			}
			frame, body, err := readVerification(w, r)
			if err != nil {
				http.Error(w, "invalid verification frame", http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
			fence := verificationFence{v: v, path: path, mount: mount, tag: frame.Tag}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), verificationKey{}, fence)))
		})
	})
}

type verificationFrame struct {
	Version int             `json:"verification"`
	Tag     string          `json:"tag"`
	Request json.RawMessage `json:"request"`
}

type verificationRequest struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      string         `json:"id"`
	Method  string         `json:"method"`
	Params  map[string]any `json:"params"`
}

// A legacy SDK sees only this outer frame, which has no JSON-RPC version,
// method or ID. Never fall back to sending an unframed verification request.
func readVerification(w http.ResponseWriter, r *http.Request) (verificationFrame, []byte, error) {
	original := http.MaxBytesReader(w, r.Body, maxVerificationBytes)
	defer func() { _ = original.Close() }()
	var frame verificationFrame
	if err := decodeVerification(original, &frame); err != nil || frame.Version != 1 || len(frame.Tag) != 64 {
		return frame, nil, a2a.ErrInvalidRequest
	}
	var req verificationRequest
	if err := decodeVerification(bytes.NewReader(frame.Request), &req); err != nil || req.JSONRPC != "2.0" || !probeID.MatchString(req.ID) {
		return frame, nil, a2a.ErrInvalidRequest
	}
	var expected map[string]any
	switch req.Method {
	case methodSendMessage:
		expected = map[string]any{
			"message":       map[string]any{"messageId": req.ID, "role": "ROLE_USER", "parts": []any{map[string]any{"text": verificationText}}},
			"configuration": map[string]any{"returnImmediately": true},
		}
	case methodGetTask:
		handle, ok := req.Params["id"].(string)
		if !ok || handle == "" {
			return frame, nil, a2a.ErrInvalidParams
		}
		expected = map[string]any{"id": handle}
	default:
		return frame, nil, a2a.ErrUnsupportedOperation
	}
	if !reflect.DeepEqual(req.Params, expected) {
		return frame, nil, a2a.ErrInvalidParams
	}
	body, err := json.Marshal(req)
	return frame, body, err
}

func decodeVerification(r io.Reader, out any) error {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return a2a.ErrInvalidRequest
	}
	return nil
}

type verificationKey struct{}

var errStaleVerification = errors.New("stale A2A verification selection")

type verificationFence struct {
	v     *Verification
	path  string
	mount OperatorMount
	tag   string
}

func checkVerification(ctx context.Context, route gateway.A2ATaskRoute) error {
	fence, _ := ctx.Value(verificationKey{}).(verificationFence)
	if err := fence.check(route); err != nil {
		return publicError(err)
	}
	return nil
}

func (fence verificationFence) check(route gateway.A2ATaskRoute) error {
	if fence.v == nil {
		return nil
	}
	target := gateway.A2ATarget{UpstreamID: route.RegistryUpstreamID, Endpoint: route.Endpoint}
	if !eligible(fence.mount, target) || !hmac.Equal([]byte(fence.tag), []byte(fence.v.tag(fence.path, fence.mount, target))) {
		return errStaleVerification
	}
	return nil
}
