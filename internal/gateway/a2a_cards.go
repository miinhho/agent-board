package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

const a2aSchema = `
CREATE TABLE IF NOT EXISTS gateway_a2a_cards (
    namespace TEXT NOT NULL, upstream_id TEXT NOT NULL,
    streaming INTEGER NOT NULL, push INTEGER NOT NULL,
    PRIMARY KEY (namespace,upstream_id),
    FOREIGN KEY (namespace,upstream_id) REFERENCES gateway_upstreams(namespace,id)
);
CREATE TRIGGER IF NOT EXISTS clear_a2a_card AFTER UPDATE ON gateway_upstreams
WHEN NEW.protocol = 'a2a'
BEGIN DELETE FROM gateway_a2a_cards WHERE namespace=NEW.namespace AND upstream_id=NEW.id; END;
`

const pushAccessCheck = `CHECK (
    (access_authority IS NULL AND access_credential IS NULL AND relay_url IS NULL)
    OR (COALESCE(access_authority,'') <> '' AND COALESCE(access_credential,'') <> '' AND COALESCE(relay_url,'') <> '')
)`

const a2aPushSchema = `
CREATE TABLE IF NOT EXISTS gateway_a2a_push (
    task_id TEXT NOT NULL REFERENCES gateway_a2a_tasks(id),
    id TEXT NOT NULL,
    remote_id TEXT NOT NULL UNIQUE,
    credential_hash BLOB NOT NULL UNIQUE,
    destination TEXT NOT NULL,
    notification_token TEXT NOT NULL,
    access_authority TEXT, access_credential TEXT, relay_url TEXT,
    ` + pushAccessCheck + `,
    PRIMARY KEY (task_id, id)
);
CREATE TABLE IF NOT EXISTS gateway_a2a_push_pending (
    task_id TEXT NOT NULL REFERENCES gateway_a2a_tasks(id),
    id TEXT NOT NULL,
    remote_id TEXT NOT NULL UNIQUE,
    credential TEXT NOT NULL,
    destination TEXT NOT NULL,
    notification_token TEXT NOT NULL,
    generated_id INTEGER NOT NULL,
    access_authority TEXT, access_credential TEXT, relay_url TEXT,
    ` + pushAccessCheck + `,
    PRIMARY KEY (task_id, id)
);
CREATE TABLE IF NOT EXISTS gateway_a2a_push_generated (
    remote_id TEXT PRIMARY KEY REFERENCES gateway_a2a_push(remote_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS gateway_a2a_push_attempts (
    remote_id TEXT PRIMARY KEY REFERENCES gateway_a2a_push_pending(remote_id) ON DELETE CASCADE,
    owner TEXT NOT NULL,
    expires INTEGER NOT NULL
);
`

// CardTarget pins discovery and the interfaces it may register.
type CardTarget struct {
	CardURL           string   `json:"card_url"`
	ApprovedEndpoints []string `json:"approved_endpoints"`
	RequireStreaming  bool     `json:"require_streaming"`
	RequirePush       bool     `json:"require_push"`
}

func (t CardTarget) Validate() error {
	if ValidateA2AHTTPS(t.CardURL) != nil || len(t.ApprovedEndpoints) == 0 {
		return fmt.Errorf("%w: invalid A2A card URL or no approved interfaces", ErrInvalid)
	}
	for _, endpoint := range t.ApprovedEndpoints {
		if ValidateA2AHTTPS(endpoint) != nil {
			return fmt.Errorf("%w: invalid approved A2A interface URL", ErrInvalid)
		}
	}
	return nil
}

type CardTargets map[string]map[string]CardTarget

type A2ACardReceipt struct {
	Upstream  Upstream
	Streaming bool
	Push      bool
}

type CardRegistrar struct {
	service *Service
	targets CardTargets
	client  *http.Client
}

func NewCardRegistrar(service *Service, targets CardTargets, transport *http.Transport) *CardRegistrar {
	return &CardRegistrar{service: service, targets: targets, client: upstreamhttp.NewClient(transport)}
}

// ValidateA2AHTTPS requires TLS except for literal loopback test/development addresses.
func ValidateA2AHTTPS(raw string) error {
	if err := validateEndpoint(raw); err != nil {
		return err
	}
	u, _ := url.Parse(raw)
	if u.Scheme == "https" {
		return nil
	}
	ip, err := netip.ParseAddr(u.Hostname())
	if err != nil || !ip.IsLoopback() {
		return errInvalidEndpoint
	}
	return nil
}

func (r *CardRegistrar) RegisterA2ACard(ctx context.Context, actor identity.Actor, id string) (A2ACardReceipt, error) {
	if err := r.service.authorizeOperator(ctx, actor); err != nil {
		return A2ACardReceipt{}, err
	}
	if err := ValidateID(id); err != nil {
		return A2ACardReceipt{}, err
	}
	target, ok := r.targets[actor.Namespace][id]
	if !ok {
		return A2ACardReceipt{}, ErrNotFound
	}
	check := DispatchAdmissionFrom(ctx)
	ctx, cancel := upstreamhttp.Context(ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.CardURL, nil)
	if err != nil {
		return A2ACardReceipt{}, err
	}
	req.Header.Set("Accept", "application/json")
	if check != nil {
		if err := check(ctx, true); err != nil {
			return A2ACardReceipt{}, err
		}
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return A2ACardReceipt{}, fmt.Errorf("%w: Agent Card request failed", ErrUpstream)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return A2ACardReceipt{}, fmt.Errorf("%w: Agent Card HTTP status %d", ErrUpstream, resp.StatusCode)
	}
	const limit = 1 << 20
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(b) > limit {
		return A2ACardReceipt{}, fmt.Errorf("%w: cannot read Agent Card", ErrUpstream)
	}
	var card struct {
		a2a.AgentCard
		Capabilities *a2a.AgentCapabilities `json:"capabilities"`
	}
	if err := json.Unmarshal(b, &card); err != nil || card.Name == "" || card.Version == "" || card.Capabilities == nil {
		return A2ACardReceipt{}, fmt.Errorf("%w: invalid Agent Card", ErrUpstream)
	}
	if target.RequireStreaming && !card.Capabilities.Streaming || target.RequirePush && !card.Capabilities.PushNotifications {
		return A2ACardReceipt{}, fmt.Errorf("%w: Agent Card lacks a required capability", ErrInvalid)
	}
	if len(card.SecurityRequirements) > 0 {
		anonymous := false
		for _, option := range card.SecurityRequirements {
			if len(option) == 0 {
				anonymous = true
			}
		}
		if !anonymous {
			return A2ACardReceipt{}, fmt.Errorf("%w: Agent Card requires unsupported authentication", ErrInvalid)
		}
	}
	for _, extension := range card.Capabilities.Extensions {
		if extension.Required {
			return A2ACardReceipt{}, fmt.Errorf("%w: Agent Card requires unsupported extension", ErrInvalid)
		}
	}
	for _, iface := range card.SupportedInterfaces {
		if iface == nil || iface.Tenant != "" || !compatibleVersion(iface.ProtocolVersion) || iface.ProtocolBinding != a2a.TransportProtocolJSONRPC {
			continue
		}
		for _, approved := range target.ApprovedEndpoints {
			if approved == iface.URL {
				receipt := A2ACardReceipt{
					Upstream:  Upstream{ID: id, Protocol: A2A, Endpoint: approved},
					Streaming: card.Capabilities.Streaming,
					Push:      card.Capabilities.PushNotifications,
				}
				if err := r.service.store.RegisterA2AInterface(ctx, actor.Namespace, id, approved, receipt.Streaming, receipt.Push); err != nil {
					return A2ACardReceipt{}, err
				}
				return receipt, nil
			}
		}
	}
	return A2ACardReceipt{}, fmt.Errorf("%w: no approved A2A 1.0 JSON-RPC interface", ErrInvalid)
}

func compatibleVersion(v a2a.ProtocolVersion) bool {
	if v == a2a.Version {
		return true
	}
	patch, ok := strings.CutPrefix(string(v), string(a2a.Version)+".")
	return ok && patch != "" && strings.Trim(patch, "0123456789") == ""
}

func (s *SQLiteStore) RegisterA2AInterface(ctx context.Context, namespace, id, endpoint string, streaming, push bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, putUpstreamSQL, namespace, id, A2A, endpoint)
	if err = requireChange(res, err, ErrConflict); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO gateway_a2a_cards(namespace,upstream_id,streaming,push) VALUES(?,?,?,?)`, namespace, id, streaming, push); err != nil {
		return err
	}
	return tx.Commit()
}

// A2AFeatures returns the optional operations the registered card supports.
// Explicit URL registrations negotiate support with the remote server.
func (s *Service) A2AFeatures(ctx context.Context, p identity.Actor, capability, endpoint string) (streaming, push bool, err error) {
	if err := ValidatePrincipal(p); err != nil {
		return false, false, err
	}
	return s.store.A2AFeatures(ctx, p, capability, endpoint)
}
