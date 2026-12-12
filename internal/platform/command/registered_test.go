package command

import (
	"errors"
	"strings"
	"testing"
)

func TestRegisteredPinValidation(t *testing.T) {
	valid := RegisteredPin{
		Namespace: "team-a", CapabilityID: "Inventory", CapabilityRevision: "v1.0", CommandID: "lookup",
		CommandRevision: strings.Repeat("1", 64), Mode: RegisteredCLIMode, Digest: strings.Repeat("a9", 32),
	}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(*RegisteredPin)
	}{
		{"namespace", func(p *RegisteredPin) { p.Namespace = "team/A" }},
		{"capability", func(p *RegisteredPin) { p.CapabilityID = "inventory/other" }},
		{"capability revision", func(p *RegisteredPin) { p.CapabilityRevision = " v1" }},
		{"command", func(p *RegisteredPin) { p.CommandID = "" }},
		{"command revision", func(p *RegisteredPin) { p.CommandRevision = "v1\x00ignored" }},
		{"mode", func(p *RegisteredPin) { p.Mode = "script" }},
		{"short digest", func(p *RegisteredPin) { p.Digest = p.Digest[:63] }},
		{"uppercase digest", func(p *RegisteredPin) { p.Digest = strings.ToUpper(p.Digest) }},
		{"nonhex digest", func(p *RegisteredPin) { p.Digest = "g" + p.Digest[1:] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pin := valid
			tc.change(&pin)
			if err := pin.Validate(); !errors.Is(err, ErrInvalidRegisteredPin) {
				t.Fatalf("Validate error = %v; want invalid pin", err)
			}
		})
	}
}
