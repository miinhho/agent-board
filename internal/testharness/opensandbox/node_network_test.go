package main

import (
	"encoding/json"
	"testing"

	"github.com/moby/moby/api/types/container"
)

func TestVerifyNodeBridge(t *testing.T) {
	const bridgeID = "ff4676792c4784c46468d2082fa3e33379bf55b4cdbce941359366c04f53d650"
	for _, tt := range []struct {
		name      string
		networks  string
		wantError bool
	}{
		{"engine-keyed name", `{"ab-mounted":{"NetworkID":"` + bridgeID + `"}}`, false},
		{"ID-keyed map", `{"` + bridgeID + `":{"NetworkID":"` + bridgeID + `"}}`, false},
		{"key cannot substitute for ID", `{"` + bridgeID + `":{"NetworkID":"other"}}`, true},
		{"unexpected fallback bridge", `{"ab-mounted":{"NetworkID":"` + bridgeID + `"},"reaper_default":{"NetworkID":"fallback"}}`, true},
		{"missing endpoint", `{"ab-mounted":null}`, true},
		{"no attachments", `{}`, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var inspect container.InspectResponse
			if err := json.Unmarshal([]byte(`{"NetworkSettings":{"Networks":`+tt.networks+`}}`), &inspect); err != nil {
				t.Fatal(err)
			}
			if err := verifyNodeBridge(inspect.NetworkSettings.Networks, bridgeID); (err != nil) != tt.wantError {
				t.Fatalf("verifyNodeBridge: got %v, want error %t", err, tt.wantError)
			}
		})
	}
}
