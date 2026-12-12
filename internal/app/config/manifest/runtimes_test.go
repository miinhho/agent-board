package manifest

import (
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/app/config/configtest"
)

func TestBootstrapGatewayRuntimeInputs(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		options    configtest.GatewayRuntimeOptions
	}{
		{name: "remote artifact", options: configtest.GatewayRuntimeOptions{ArtifactPath: "https://catalog.test/artifact.wasm"}, want: "manifest-invalid"},
		{name: "artifact digest mismatch", options: configtest.GatewayRuntimeOptions{Digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, want: "preflight-input"},
		{name: "timeout over execution limit", options: configtest.GatewayRuntimeOptions{Timeout: "5m1s"}, want: "preflight-input"},
		{name: "grant for different capability revision", options: configtest.GatewayRuntimeOptions{GrantRevision: "other"}, want: "preflight-input"},
		{name: "cleartext non-loopback destination", options: configtest.GatewayRuntimeOptions{GrantDestination: "http://catalog.test/inventory"}, want: "preflight-input"},
		{name: "token path traverses parent", options: configtest.GatewayRuntimeOptions{GrantFile: "keys/../keys/automation"}, want: "manifest-invalid"},
		{name: "missing token", options: configtest.GatewayRuntimeOptions{GrantFile: "keys/nonexistent"}, want: "preflight-input"},
		{name: "token over broker bound", options: configtest.GatewayRuntimeOptions{GrantFile: "keys/oversize"}, want: "preflight-input"},
		{name: "Workspace target shadows runtime", options: configtest.GatewayRuntimeOptions{ShadowedByWorkspace: true}, want: "manifest-invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := configtest.WriteGatewayRuntimeManifest(t, tc.options)
			_, err := Prepare(path)
			if got := FailureCategory(err); got != tc.want {
				t.Fatalf("check result = %q; want %q", got, tc.want)
			}
			if tc.options.ShadowedByWorkspace && !strings.Contains(err.Error(), "duplicate registered command target") {
				t.Fatalf("expected approved Workspace command collision, got %v", err)
			}
			configtest.AssertGatewayRuntimeStateUntouched(t, path)
		})
	}
}
