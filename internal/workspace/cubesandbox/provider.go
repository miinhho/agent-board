// Package cubesandbox implements Workspace using TencentCloud/CubeSandbox's
// CubeAPI lifecycle and the guest envd Process service through CubeProxy.
package cubesandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/workspace"
)

const referenceKey = "agent-board-workspace"

var label = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

type Config struct {
	URL, APIKey, Domain, ProxyURL string
	// Templates maps operator-approved image digests to immutable Cube template IDs.
	Templates map[string]string
}
type Provider struct {
	cfg  Config
	http *http.Client
}

var _ workspace.Provider = (*Provider)(nil)

func New(cfg Config) (*Provider, error) {
	if cfg.Domain == "" {
		cfg.Domain = "cube.app"
	}
	for _, part := range strings.Split(cfg.Domain, ".") {
		if !label.MatchString(part) || len(part) > 63 {
			return nil, errors.New("invalid CubeSandbox proxy domain")
		}
	}
	endpoints := []string{cfg.URL}
	if cfg.ProxyURL != "" {
		endpoints = append(endpoints, cfg.ProxyURL)
	}
	for _, endpoint := range endpoints {
		u, err := url.Parse(endpoint)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Trim(u.Path, "/") != "" {
			return nil, errors.New("CubeSandbox endpoints must be HTTP(S) origins without embedded credentials")
		}
	}
	cfg.URL = strings.TrimRight(cfg.URL, "/")
	cfg.ProxyURL = strings.TrimRight(cfg.ProxyURL, "/")
	for image, id := range cfg.Templates {
		if image == "" || !strings.HasPrefix(id, "tpl-") || !label.MatchString(id) {
			return nil, errors.New("CubeSandbox template mappings require an image and immutable template ID")
		}
	}
	return &Provider{cfg: cfg, http: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

// CubeAPI only issues the proxy credential at creation. The provider binding
// is private Workspace store data, not an identifier suitable for logs or RPCs.
type binding struct {
	ID    string `json:"sandboxID"`
	Token string `json:"trafficAccessToken,omitempty"`
	Envd  string `json:"envdAccessToken,omitempty"`
}

func (b binding) opaque() string { raw, _ := json.Marshal(b); return string(raw) }
func decodeBinding(raw string) (binding, error) {
	var b binding
	if json.Unmarshal([]byte(raw), &b) != nil || !validID(b.ID) {
		return binding{}, errors.New("invalid private CubeSandbox binding")
	}
	return b, nil
}
func validID(id string) bool { return len(id) <= 57 && label.MatchString(id) }

type info struct {
	ID       string            `json:"sandboxID"`
	State    string            `json:"state"`
	EndAt    time.Time         `json:"endAt"`
	Metadata map[string]string `json:"metadata"`
}

type statusError int

func (s statusError) Error() string { return fmt.Sprintf("CubeAPI returned HTTP %d", int(s)) }
func (p *Provider) control(ctx context.Context, method, path string, body, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var r io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, p.cfg.URL+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if p.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return statusError(resp.StatusCode)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}
func (p *Provider) Create(ctx context.Context, ref, image string, ttl time.Duration) (workspace.Runtime, error) {
	template := image
	if id, ok := p.cfg.Templates[image]; ok {
		template = id
	}
	var created struct {
		binding
		Template string `json:"templateID"`
	}
	expiry := time.Now().Add(ttl)
	err := p.control(ctx, http.MethodPost, "/sandboxes", map[string]any{
		"templateID":            template,
		"timeout":               int64(ttl / time.Second),
		"metadata":              map[string]string{referenceKey: ref},
		"network":               map[string]bool{"allowPublicTraffic": false},
		"allow_internet_access": false,
		"lifecycle":             map[string]any{"onTimeout": "kill", "autoResume": false},
	}, &created)
	if err != nil {
		switch err {
		case statusError(400), statusError(401), statusError(403), statusError(404), statusError(422):
			return workspace.Runtime{}, fmt.Errorf("%w: %w", workspace.ErrCreateRejected, err)
		}
		return workspace.Runtime{}, err
	}
	if !validID(created.ID) {
		return workspace.Runtime{}, errors.New("CubeAPI returned an invalid sandbox ID")
	}
	runtime := workspace.Runtime{ID: created.opaque(), State: "created", ExpiresAt: expiry}
	if created.Token == "" || created.Template != template {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err := p.Delete(cleanup, runtime.ID)
		return runtime, errors.Join(errors.New("CubeAPI did not attest the requested template and private traffic token"), err)
	}
	return runtime, nil
}
func (p *Provider) FindForDeletion(ctx context.Context, ref string) (workspace.Runtime, error) {
	var list []info
	filter := url.Values{referenceKey: {ref}}.Encode()
	err := p.control(ctx, http.MethodGet, "/sandboxes?metadata="+url.QueryEscape(filter), nil, &list)
	if err != nil {
		return workspace.Runtime{}, err
	}
	if len(list) == 0 {
		return workspace.Runtime{}, workspace.ErrNotFound
	}
	if len(list) != 1 || list[0].Metadata[referenceKey] != ref || !validID(list[0].ID) {
		return workspace.Runtime{}, errors.New("CubeAPI did not uniquely identify the workspace")
	}
	return workspace.Runtime{ID: binding{ID: list[0].ID}.opaque(), State: list[0].State, ExpiresAt: list[0].EndAt}, nil
}
func (p *Provider) Find(ctx context.Context, ref string) (workspace.Runtime, error) {
	_, err := p.FindForDeletion(ctx, ref)
	if err != nil {
		return workspace.Runtime{}, err
	}
	return workspace.Runtime{}, fmt.Errorf("%w: CubeAPI cannot reissue the creation-time traffic token", workspace.ErrCreateUnknown)
}
func (p *Provider) Get(ctx context.Context, raw string) (workspace.Runtime, error) {
	b, err := decodeBinding(raw)
	if err != nil {
		return workspace.Runtime{}, err
	}
	var current info
	if err := p.control(ctx, http.MethodGet, "/sandboxes/"+b.ID, nil, &current); err != nil {
		if err == statusError(404) {
			return workspace.Runtime{}, workspace.ErrNotFound
		}
		return workspace.Runtime{}, err
	}
	if current.ID != b.ID || current.EndAt.IsZero() || current.State == "" {
		return workspace.Runtime{}, errors.New("CubeAPI returned incomplete sandbox identity, state or deadline")
	}
	return workspace.Runtime{ID: raw, State: current.State, ExpiresAt: current.EndAt}, nil
}
func (p *Provider) Delete(ctx context.Context, raw string) error {
	b, err := decodeBinding(raw)
	if err != nil {
		return err
	}
	err = p.control(ctx, http.MethodDelete, "/sandboxes/"+b.ID, nil, nil)
	if err == statusError(404) {
		return workspace.ErrNotFound
	}
	return err
}
