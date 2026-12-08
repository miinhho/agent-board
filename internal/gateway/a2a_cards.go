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
    tenant TEXT NOT NULL, upstream_id TEXT NOT NULL,
    streaming INTEGER NOT NULL, push INTEGER NOT NULL,
    PRIMARY KEY (tenant,upstream_id),
    FOREIGN KEY (tenant,upstream_id) REFERENCES gateway_upstreams(tenant,id)
);
CREATE TRIGGER IF NOT EXISTS clear_a2a_card AFTER UPDATE ON gateway_upstreams
WHEN NEW.protocol = 'a2a'
BEGIN DELETE FROM gateway_a2a_cards WHERE tenant=NEW.tenant AND upstream_id=NEW.id; END;
CREATE TABLE IF NOT EXISTS gateway_a2a_push (
    task_id TEXT NOT NULL REFERENCES gateway_a2a_tasks(id),
    id TEXT NOT NULL,
    remote_id TEXT NOT NULL UNIQUE,
    credential_hash BLOB NOT NULL UNIQUE,
    destination TEXT NOT NULL,
    notification_token TEXT NOT NULL,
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

// CardRegistration pins both ends of discovery. A card is not authority to
// contact a new host/path, enable an extension, or inherit an ingress identity.
type CardRegistration struct {
	Operator          identity.Principal `json:"operator"`
	UpstreamID        string             `json:"upstream_id"`
	CardURL           string             `json:"card_url"`
	ApprovedEndpoints []string           `json:"approved_endpoints"`
	RequireStreaming  bool               `json:"require_streaming"`
	RequirePush       bool               `json:"require_push"`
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

func (s *Service) RegisterA2ACard(ctx context.Context, spec CardRegistration, transport http.RoundTripper) error {
	if err := s.authorizeOperator(spec.Operator); err != nil {
		return err
	}
	if err := ValidateID(spec.UpstreamID); err != nil {
		return err
	}
	if err := ValidateA2AHTTPS(spec.CardURL); err != nil {
		return err
	}
	if len(spec.ApprovedEndpoints) == 0 {
		return ErrInvalid
	}
	for _, endpoint := range spec.ApprovedEndpoints {
		if err := ValidateA2AHTTPS(endpoint); err != nil {
			return err
		}
	}
	ctx, cancel := upstreamhttp.Context(ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, spec.CardURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := upstreamhttp.NewClient(transport).Do(req)
	if err != nil {
		return fmt.Errorf("%w: Agent Card request failed", ErrUpstream)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: Agent Card HTTP status %d", ErrUpstream, resp.StatusCode)
	}
	const limit = 1 << 20
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(b) > limit {
		return fmt.Errorf("%w: cannot read Agent Card", ErrUpstream)
	}
	var card struct {
		a2a.AgentCard
		Capabilities *a2a.AgentCapabilities `json:"capabilities"`
	}
	if err := json.Unmarshal(b, &card); err != nil || card.Name == "" || card.Version == "" || card.Capabilities == nil {
		return fmt.Errorf("%w: invalid Agent Card", ErrUpstream)
	}
	if spec.RequireStreaming && !card.Capabilities.Streaming || spec.RequirePush && !card.Capabilities.PushNotifications {
		return fmt.Errorf("%w: Agent Card lacks a required capability", ErrInvalid)
	}
	if len(card.SecurityRequirements) > 0 {
		anonymous := false
		for _, option := range card.SecurityRequirements {
			if len(option) == 0 {
				anonymous = true
			}
		}
		if !anonymous {
			return fmt.Errorf("%w: Agent Card requires unsupported authentication", ErrInvalid)
		}
	}
	for _, extension := range card.Capabilities.Extensions {
		if extension.Required {
			return fmt.Errorf("%w: Agent Card requires unsupported extension", ErrInvalid)
		}
	}
	for _, iface := range card.SupportedInterfaces {
		if iface == nil || iface.Tenant != "" || !compatibleVersion(iface.ProtocolVersion) || iface.ProtocolBinding != a2a.TransportProtocolJSONRPC {
			continue
		}
		for _, approved := range spec.ApprovedEndpoints {
			if approved == iface.URL {
				return s.store.RegisterA2AInterface(ctx, spec.Operator.TenantID, spec.UpstreamID, approved, card.Capabilities.Streaming, card.Capabilities.PushNotifications)
			}
		}
	}
	return fmt.Errorf("%w: no approved A2A 1.0 JSON-RPC interface", ErrInvalid)
}

func compatibleVersion(v a2a.ProtocolVersion) bool {
	if v == a2a.Version {
		return true
	}
	patch, ok := strings.CutPrefix(string(v), string(a2a.Version)+".")
	return ok && patch != "" && strings.Trim(patch, "0123456789") == ""
}

func (s *SQLiteStore) RegisterA2AInterface(ctx context.Context, tenant, id, endpoint string, streaming, push bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, putUpstreamSQL, tenant, id, A2A, endpoint)
	if err = requireChange(res, err, ErrConflict); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO gateway_a2a_cards(tenant,upstream_id,streaming,push) VALUES(?,?,?,?)`, tenant, id, streaming, push); err != nil {
		return err
	}
	return tx.Commit()
}

// A2AFeatures returns the optional operations the registered card supports.
// Explicit URL registrations negotiate support with the remote server.
func (s *Service) A2AFeatures(ctx context.Context, p identity.Principal, capability, endpoint string) (streaming, push bool, err error) {
	if err := ValidatePrincipal(p); err != nil {
		return false, false, err
	}
	return s.store.A2AFeatures(ctx, p, capability, endpoint)
}

func (s *SQLiteStore) A2AFeatures(ctx context.Context, p identity.Principal, capability, endpoint string) (streaming, push bool, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT
		COALESCE((SELECT streaming FROM gateway_a2a_cards WHERE tenant=c.tenant AND upstream_id=u.id),1),
		COALESCE((SELECT push FROM gateway_a2a_cards WHERE tenant=c.tenant AND upstream_id=u.id),1)
		`+authorizedA2ARoute+` AND u.endpoint=?`, p.TenantID, capability, p.Kind, p.SubjectID, endpoint).Scan(&streaming, &push)
	return streaming, push, classifyLookup(err)
}
