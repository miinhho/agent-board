package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/miinhho/agent-board/internal/gateway/internal/upstreamhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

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

// A2AFeatures returns the optional operations the registered card supports.
// Explicit URL registrations negotiate support with the remote server.
func (s *Service) A2AFeatures(ctx context.Context, p identity.Actor, capability, endpoint string) (streaming, push bool, err error) {
	if err := ValidatePrincipal(p); err != nil {
		return false, false, err
	}
	return s.store.A2AFeatures(ctx, p, capability, endpoint)
}
