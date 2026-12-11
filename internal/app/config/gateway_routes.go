package config

import (
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
)

// ValidateA2AOperator checks the operator index and its enrolled routes.
func (cfg GatewayRoutes) ValidateA2AOperator(occupied map[string]struct{}) error {
	policy := cfg.A2AOperator
	if policy == nil {
		return nil
	}
	if _, collision := occupied[policy.IndexPath]; collision || !a2ahttp.ExactVerificationPath(policy.IndexPath) {
		return errors.New("invalid or duplicate gateway.a2a_operator.index_path")
	}
	for path, fixture := range policy.Fixtures {
		_, mounted := cfg.A2A[path]
		endpoint, err := gateway.ParseA2AEndpoint(fixture.Endpoint)
		if !mounted || !a2ahttp.ExactVerificationPath(path) || gateway.ValidateID(fixture.UpstreamID) != nil ||
			err != nil || endpoint.Scheme != "https" {
			return fmt.Errorf("invalid gateway.a2a_operator fixture for path %q", path)
		}
	}
	return nil
}
