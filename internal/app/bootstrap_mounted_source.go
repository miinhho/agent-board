package app

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
)

type bootstrapMountedSource struct {
	bundle, identity       string
	bundlePin, identityPin [sha256.Size]byte
}

func (s bootstrapSecretSource) selectMounted(dir, bundlePin string, identityPin json.RawMessage) (bootstrapMountedSource, error) {
	var source bootstrapMountedSource
	if !decodeBootstrapDigest(bundlePin, &source.bundlePin) {
		return bootstrapMountedSource{}, errBootstrapCustody
	}
	switch s.Source {
	case "mounted":
		source.bundle = "secrets.json"
		if len(identityPin) != 0 {
			return bootstrapMountedSource{}, errBootstrapCustody
		}
	case "age":
		source.bundle, source.identity = "secrets.age", "identity.age"
		var pin string
		if s.Unlock != "identity" || s.literalIdentityPath != dir+"/"+source.identity ||
			json.Unmarshal(identityPin, &pin) != nil || !decodeBootstrapDigest(pin, &source.identityPin) {
			return bootstrapMountedSource{}, errBootstrapCustody
		}
	default:
		return bootstrapMountedSource{}, errBootstrapCustody
	}
	if s.literalPath != dir+"/"+source.bundle {
		return bootstrapMountedSource{}, errBootstrapCustody
	}
	return source, nil
}

func decodeBootstrapDigest(pin string, digest *[sha256.Size]byte) bool {
	if len(pin) != hex.EncodedLen(len(digest)) {
		return false
	}
	_, err := hex.Decode(digest[:], []byte(pin))
	return err == nil
}

func (p bootstrapPlan) preflightMounted(in bootstrapInputs, source bootstrapMountedSource, openSlot func(string) (io.ReadCloser, error)) (bootstrapReady, error) {
	bundle, err := openSlot(source.bundle)
	if err != nil {
		return bootstrapReady{}, err
	}
	defer func() { _ = bundle.Close() }()
	in.source, in.mounted = bundle, &source
	if source.identity != "" {
		identity, err := openSlot(source.identity)
		if err != nil {
			return bootstrapReady{}, err
		}
		defer func() { _ = identity.Close() }()
		in.identity = identity
	}
	return p.preflight(in, nil)
}
