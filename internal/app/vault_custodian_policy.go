package app

import (
	"slices"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/vault"
)

type vaultCustodianPolicy struct {
	Scope      string
	Deployment vault.EntryID
	Roles      []string
	Locations  map[vault.EntryID]custodyLocation
}

type custodyLocation struct {
	Recipients map[vault.EntryID][]string `json:"recipients"`
	Backups    []vault.VaultRevision      `json:"historical_backups"`
}

func (r vaultCustodianPolicy) validPolicy() bool {
	if !validBootstrapName(r.Scope) || !validBootstrapHexID(string(r.Deployment)) || len(r.Roles) == 0 || len(r.Roles) > 16 || !slices.IsSorted(r.Roles) || r.Locations == nil {
		return false
	}
	for i, role := range r.Roles {
		if !validBootstrapName(role) || len(role) > 64 || (i > 0 && r.Roles[i-1] == role) {
			return false
		}
	}
	for location, grants := range r.Locations {
		if !validBootstrapHexID(string(location)) {
			return false
		}
		for id, purposes := range grants.Recipients {
			if !validBootstrapHexID(string(id)) || len(purposes) == 0 {
				return false
			}
			for i, purpose := range purposes {
				switch purpose {
				case vault.VaultCustodyRead, vault.VaultCustodyStage, vault.VaultCustodyActivate, vault.VaultCustodyStageLaunchPin, vault.VaultCustodyRevalidateLaunchPin:
					if slices.Contains(purposes[:i], purpose) {
						return false
					}
				default:
					return false
				}
			}
		}
		for _, revision := range grants.Backups {
			if revision.Mode != "identity" || revision.Generation == 0 || !validBootstrapHexID(string(revision.ID)) || !validBootstrapHexID(string(revision.Identity)) ||
				len(revision.CiphertextSHA256) != 64 || strings.Trim(revision.CiphertextSHA256, "0123456789abcdef") != "" {
				return false
			}
		}
	}
	return true
}

// The policy grants only the proposed identity; Original is never a key
// selector. A non-nil pinRoles denotes a pin request, even if it has no roles.
func (r vaultCustodianPolicy) allows(scope, purpose string, intent vault.VaultIntent, pinRoles *[]string) bool {
	location, ok := r.Locations[intent.Enrollment.Location]
	if !ok || scope != r.Scope || intent.Enrollment.Deployment != r.Deployment || intent.Proposed.Mode != "identity" {
		return false
	}
	switch purpose {
	case vault.VaultCustodyRead:
		if pinRoles != nil || intent.Original != (vault.VaultRevision{}) {
			return false
		}
		if slices.Contains(location.Backups, intent.Proposed) {
			return true
		}
	case vault.VaultCustodyStage, vault.VaultCustodyActivate:
		if pinRoles != nil {
			return false
		}
	case vault.VaultCustodyStageLaunchPin, vault.VaultCustodyRevalidateLaunchPin:
		if pinRoles == nil || !slices.Equal(*pinRoles, r.Roles) {
			return false
		}
	default:
		return false
	}
	return slices.Contains(location.Recipients[intent.Proposed.Identity], purpose)
}
