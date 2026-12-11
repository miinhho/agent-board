package agentboard

import (
	"bytes"
	"encoding/json"
	"io"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Gateway exposes tool discovery, invocation and registry operations. The
// server applies grants to discovery and checks operator authority for writes.
type Gateway struct {
	Tools        GatewayTools
	Capabilities GatewayCapabilities
	Admin        GatewayAdmin
	role         role
}

func (g *Gateway) initFacets() {
	r := &g.role
	g.Tools = GatewayTools{r}
	g.Capabilities = GatewayCapabilities{r}
	g.Admin = GatewayAdmin{
		Upstreams: Upstreams{r}, Capabilities: CapabilityRegistry{r},
		VirtualServers: VirtualServers{r}, Grants: Grants{r},
	}
}

// JSON is a JSON object. Decoded numbers use json.Number so integer values need
// not round through float64. Use json.Number for exact numeric literals in inputs.
type JSON = map[string]any

type Protocol int32

const (
	ProtocolMCP Protocol = 1
	ProtocolA2A Protocol = 2
)

func encodeObject(value JSON) ([]byte, error) {
	if value == nil {
		return []byte("{}"), nil
	}
	return encodeJSON(value)
}

func encodeJSON(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid JSON input: %v", err)
	}
	return data, nil
}

func decodeJSON(data []byte, dest any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(dest); err != nil {
		return status.Errorf(codes.Internal, "invalid JSON response: %v", err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return status.Error(codes.Internal, "invalid JSON response: trailing data")
	}
	return nil
}
