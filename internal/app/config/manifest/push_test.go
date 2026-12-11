package manifest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
)

func TestBootstrapPushEnrollmentRejectsUnscopedInputs(t *testing.T) {
	dir := t.TempDir()
	const provider = "https://provider.example/agent"
	const destination = "https://receiver.example/webhook"
	good := a2ahttp.PushScope{Namespace: "red", Capability: "agent", Upstream: provider, URL: destination}
	const file = "push-credential.json"
	routes := map[string]a2ahttp.Route{"/agent": {Namespace: "red", CapabilityID: "agent"}}
	dest := bootstrapPushDestination{Scope: good, BearerFile: file, ProviderLeaf: strings.Repeat("a", 64), DestinationLeaf: strings.Repeat("b", 64)}
	for _, tc := range []struct {
		name, relay string
		d           bootstrapPushDestination
	}{
		{"http", "http://127.0.0.1/notify", dest},
		{"route collision", "https://relay.example/agent", dest},
		{"encoded route", "https://relay.example/%61gent", dest},
		{"invalid pin", "https://relay.example/notify", bootstrapPushDestination{Scope: good, BearerFile: file}},
		{"one origin two pins", "https://relay.example/notify", bootstrapPushDestination{Scope: a2ahttp.PushScope{Namespace: "red", Capability: "agent", Upstream: provider, URL: "https://PROVIDER.example.:443/notify"}, BearerFile: file, ProviderLeaf: dest.ProviderLeaf, DestinationLeaf: dest.DestinationLeaf}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := bootstrapPushManifest{RelayURL: tc.relay, Destinations: []bootstrapPushDestination{tc.d}}
			if _, err := manifest.plan(dir, routes, map[string]struct{}{"/agent": {}}); err == nil {
				t.Fatal("accepted an invalid push policy")
			}
		})
	}
	manifest := bootstrapPushManifest{RelayURL: "https://relay.example/notify", Destinations: []bootstrapPushDestination{dest}}
	plan, err := manifest.plan(dir, routes, map[string]struct{}{"/agent": {}})
	mustWork(t, err)
	wrong := good
	wrong.Upstream += "/different"
	for _, tc := range []struct {
		name string
		data *bootstrapPushSecret
	}{
		{"missing", nil},
		{"wrong tuple", &bootstrapPushSecret{Scope: wrong, Bearer: "fixture"}},
		{"header bytes", &bootstrapPushSecret{Scope: good, Bearer: "fixture\r\nInjected: value"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.data != nil {
				content, err := json.Marshal(tc.data)
				mustWork(t, err)
				writeBootstrapFiles(t, dir, map[string][]byte{file: content})
			} else {
				_ = os.Remove(filepath.Join(dir, file))
			}
			if _, err := plan.preflight(); err == nil {
				t.Fatal("accepted an unscoped push credential")
			}
		})
	}
}
