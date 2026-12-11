package a2ahttp

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"

	"github.com/miinhho/agent-board/internal/gateway"
)

// ConfiguredGrantSource resolves an exact mount on this listener. The operator
// must already be admitted; Gateway rechecks that authority for the read.
func (v *Verification) ConfiguredGrantSource(namespace, path, expectedCapability string) (gateway.ConfiguredGrantSource, error) {
	mount, ok := v.mounts[path]
	if !ok || mount.Namespace != namespace {
		return gateway.ConfiguredGrantSource{}, gateway.ErrNotFound
	}
	if mount.CapabilityID != expectedCapability {
		return gateway.ConfiguredGrantSource{}, gateway.ErrStaleGrantSource
	}
	fields, _ := json.Marshal([4]string{"gateway-configured-grants/a2a/v1", namespace, path, mount.CapabilityID})
	hash := hmac.New(sha256.New, v.grantCursorKey[:])
	hash.Write(fields)
	var scope [sha256.Size]byte
	hash.Sum(scope[:0])
	return gateway.A2AGrantSource(mount.CapabilityID, scope), nil
}
