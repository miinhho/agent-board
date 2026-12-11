package app

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/miinhho/agent-board/internal/app/config"
	"io"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
)

type bootstrapPushManifest struct {
	RelayURL     string                     `json:"relay_url"`
	Destinations []bootstrapPushDestination `json:"destinations"`
}

type bootstrapPushDestination struct {
	Scope           a2ahttp.PushScope `json:"scope"`
	ProviderLeaf    string            `json:"provider_leaf_sha256"`
	DestinationLeaf string            `json:"destination_leaf_sha256"`
	BearerFile      string            `json:"bearer_file"`
}

type bootstrapPushSecret struct {
	Scope  a2ahttp.PushScope `json:"scope"`
	Bearer string            `json:"bearer"`
}

type bootstrapPushPlan struct {
	manifest   *bootstrapPushManifest
	enrollment *a2ahttp.PushEnrollment
}

type bootstrapPushReady struct {
	policy     a2ahttp.PushPolicy
	enrollment *a2ahttp.PushEnrollment
}

func (bootstrapPushReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted A2A push settings]")
}

func (m *bootstrapPushManifest) plan(dir string, routes map[string]a2aRoute, occupied map[string]struct{}) (*bootstrapPushPlan, error) {
	invalid := fmt.Errorf("%w: invalid gateway.a2a_push policy", errBootstrapManifest)
	enrollment, err := a2ahttp.NewPushEnrollment(m.RelayURL)
	if err != nil || !validRoute(enrollment.Path()) || len(m.Destinations) == 0 {
		return nil, invalid
	}
	if _, collision := occupied[enrollment.Path()]; collision {
		return nil, invalid
	}
	occupied[enrollment.Path()] = struct{}{}
	type mount struct{ namespace, capability string }
	mounted := make(map[mount]struct{}, len(routes))
	for _, route := range routes {
		mounted[mount{route.Namespace, route.CapabilityID}] = struct{}{}
	}
	for i := range m.Destinations {
		d := &m.Destinations[i]
		var provider, destination [sha256.Size]byte
		if _, ok := mounted[mount{d.Scope.Namespace, d.Scope.Capability}]; !ok || !resolveBootstrapFile(dir, &d.BearerFile) || !decodeBootstrapDigest(d.ProviderLeaf, &provider) || !decodeBootstrapDigest(d.DestinationLeaf, &destination) || enrollment.Add(d.Scope, provider, destination) != nil {
			return nil, invalid
		}
	}
	return &bootstrapPushPlan{manifest: m, enrollment: enrollment}, nil
}

func decodeBootstrapDigest(s string, out *[sha256.Size]byte) bool {
	if len(s) != 2*len(out) {
		return false
	}
	_, err := hex.Decode(out[:], []byte(s))
	return err == nil
}

func (p *bootstrapPushPlan) preflight() (*bootstrapPushReady, error) {
	policy := a2ahttp.PushPolicy{
		RelayURL:     p.manifest.RelayURL,
		Destinations: make([]a2ahttp.PushDestination, 0, len(p.manifest.Destinations)),
	}
	for _, d := range p.manifest.Destinations {
		payload, err := config.ReadFile(d.BearerFile, maxCredentialBytes)
		if err != nil {
			return nil, err
		}
		var secret bootstrapPushSecret
		valid := config.DecodeDeploymentJSON(payload, &secret)
		clear(payload)
		if !valid || secret.Scope != d.Scope {
			return nil, errors.New("push bearer scope does not match the configured destination")
		}
		policy.Destinations = append(policy.Destinations, a2ahttp.PushDestination{
			PushScope: d.Scope, Bearer: secret.Bearer,
		})
	}
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	return &bootstrapPushReady{policy: policy, enrollment: p.enrollment}, nil
}

func (r *bootstrapPushReady) relay(svc *gateway.Service, admission *gatewayAdmission, transport *a2ahttp.PushTransport) (*a2ahttp.PushRelay, error) {
	if admission.pushCredential == nil {
		return nil, gateway.ErrAuthorityUnavailable
	}
	return a2ahttp.NewInstalledPushRelay(svc, r.policy, transport, admission.checkPushCredential)
}
