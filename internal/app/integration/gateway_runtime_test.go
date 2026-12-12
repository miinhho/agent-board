package integration_test

import (
	"bytes"
	"testing"

	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

func TestBootstrapGatewayRuntimePreflight(t *testing.T) {
	wasm := configtest.GatewayRuntimeWASM()
	for _, tc := range []struct {
		name, want string
		source     []byte
	}{
		{name: "valid without guest instantiation"},
		{name: "invalid WASM with matching digest", source: []byte("not a WASM module"), want: "preflight-input"},
		{name: "invalid ABI with matching digest", source: bytes.Replace(wasm, []byte("memory"), []byte("memori"), 1), want: "preflight-input"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := configtest.WriteGatewayRuntimeManifest(t, configtest.GatewayRuntimeOptions{Source: tc.source})
			if got := app.CheckManifest(path, toolruntime.Activate); got != tc.want {
				t.Fatalf("check result = %q; want %q", got, tc.want)
			}
			configtest.AssertGatewayRuntimeStateUntouched(t, path)
		})
	}
}
