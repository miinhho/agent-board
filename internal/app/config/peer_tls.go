package config

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
)

func VerifyPeerLeaf(leaf *x509.Certificate) func(tls.ConnectionState) error {
	pin := sha256.Sum256(leaf.Raw)
	return func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || sha256.Sum256(state.VerifiedChains[0][0].Raw) != pin {
			return errors.New("unenrolled decision server certificate")
		}
		return nil
	}
}
