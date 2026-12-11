package app

import (
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/vault"
)

func TestVaultCustodianPolicy(t *testing.T) {
	location := vault.EntryID(strings.Repeat("a", 32))
	deployment := vault.EntryID(strings.Repeat("b", 32))
	active := vault.EntryID(strings.Repeat("c", 32))
	historic := vault.VaultRevision{
		ID: vault.EntryID(strings.Repeat("d", 32)), Generation: 2, Mode: "identity",
		Identity: vault.EntryID(strings.Repeat("e", 32)), CiphertextSHA256: strings.Repeat("f", 64),
	}
	r := vaultCustodianPolicy{
		Locations: map[vault.EntryID]custodyLocation{location: {
			Recipients: map[vault.EntryID][]string{active: {vault.VaultCustodyStage, vault.VaultCustodyStageLaunchPin, vault.VaultCustodyRevalidateLaunchPin}},
			Backups:    []vault.VaultRevision{historic},
		}},
		Roles: []string{"access", "inbox"}, Scope: "installed", Deployment: deployment,
	}
	if !r.validPolicy() {
		t.Fatal("valid enrollment refused")
	}
	proposal := historic
	proposal.Identity = active
	proposal.ID = vault.EntryID(strings.Repeat("1", 32))
	proposal.Generation++
	intent := vault.VaultIntent{Enrollment: vault.VaultEnrollment{Deployment: deployment, Location: location}, Proposed: proposal}
	otherDeployment, otherLocation := intent, intent
	otherDeployment.Enrollment.Deployment = location
	otherLocation.Enrollment.Location = deployment
	restored := intent
	restored.Proposed = historic
	tampered := restored
	tampered.Proposed.CiphertextSHA256 = strings.Repeat("1", 64)
	for _, tc := range []struct {
		name, scope, purpose string
		intent               vault.VaultIntent
		pinRoles             *[]string
		allow                bool
	}{
		{"explicit stage", r.Scope, vault.VaultCustodyStage, intent, nil, true},
		{"other deployment", r.Scope, vault.VaultCustodyStage, otherDeployment, nil, false},
		{"other location", r.Scope, vault.VaultCustodyStage, otherLocation, nil, false},
		{"other scope", "other", vault.VaultCustodyStage, intent, nil, false},
		{"activation not implied by stage", r.Scope, vault.VaultCustodyActivate, intent, nil, false},
		{"pin-only stage", r.Scope, vault.VaultCustodyStageLaunchPin, intent, &r.Roles, true},
		{"pin-only revalidation", r.Scope, vault.VaultCustodyRevalidateLaunchPin, intent, &r.Roles, true},
		{"pin role subset", r.Scope, vault.VaultCustodyRevalidateLaunchPin, intent, &[]string{"inbox"}, false},
		{"pin without payload", r.Scope, vault.VaultCustodyStageLaunchPin, intent, nil, false},
		{"historical read", r.Scope, vault.VaultCustodyRead, restored, nil, true},
		{"historical digest substitution", r.Scope, vault.VaultCustodyRead, tampered, nil, false},
		{"historical read does not grant staging", r.Scope, vault.VaultCustodyStage, restored, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := r.allows(tc.scope, tc.purpose, tc.intent, tc.pinRoles); got != tc.allow {
				t.Fatalf("authorized = %v, want %v", got, tc.allow)
			}
		})
	}
	r.Locations[location].Recipients[active] = []string{"*"}
	if r.validPolicy() {
		t.Fatal("wildcard purpose accepted")
	}
}
