package app

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestBootstrapInstalledInboxRequiresDedicatedEndpoints(t *testing.T) {
	dir := t.TempDir()
	const source = `{"source":"mounted","path":"bundle.json"}`
	var manifest map[string]json.RawMessage
	mustWork(t, json.Unmarshal([]byte(inboxBootstrapManifest("127.0.0.1:8000", "tls://access.test:8001", source)), &manifest))
	var split map[string]json.RawMessage
	mustWork(t, json.Unmarshal(manifest["access"], &split))
	check := func(t *testing.T, want error) {
		t.Helper()
		raw, err := json.Marshal(manifest)
		mustWork(t, err)
		plan, err := parseBootstrapManifest(raw, dir)
		if err == nil {
			err = plan.validateInstalledListeners()
		}
		if !errors.Is(err, want) {
			t.Fatalf("installed manifest decision = %v, want %v", err, want)
		}
	}
	t.Run("split rejects an unpinned decision server", func(t *testing.T) {
		check(t, errBootstrapManifest)
	})
	split["inbox_server_cert"] = json.RawMessage(`"private-access.pem"`)
	fixture, err := json.Marshal(split)
	mustWork(t, err)
	manifest["access"] = fixture
	t.Run("split accepts a separately pinned decision server locator", func(t *testing.T) {
		check(t, nil)
	})

	manifest["roles"] = json.RawMessage(`["access","inbox"]`)
	manifest["access"] = json.RawMessage(`{"authority_id":"` + testAuthorityID + `","database":{"driver":"sqlite","data_dir":"access-data"}}`)
	t.Run("joined refuses sharing the management listener", func(t *testing.T) {
		check(t, errBootstrapManifest)
	})
	var listeners map[string]json.RawMessage
	mustWork(t, json.Unmarshal(manifest["listeners"], &listeners))
	joinedListener := func(address string) {
		t.Helper()
		listeners["inbox"] = json.RawMessage(`{"grpc":"` + address + `","tls":{"cert":"joined.pem","key_ref":{"id":"` + string(accessKeyID) + `","type":"tls_private_key"}}}`)
		fixture, err := json.Marshal(listeners)
		mustWork(t, err)
		manifest["listeners"] = fixture
	}
	joinedListener("0.0.0.0:8000")
	t.Run("joined refuses wildcard bind overlap", func(t *testing.T) {
		check(t, errBootstrapManifest)
	})
	joinedListener("127.0.0.1:8002")
	t.Run("joined accepts a distinct dedicated listener", func(t *testing.T) {
		check(t, nil)
	})
}
