//go:build sdk_fixture && windows

package main

import (
	"crypto/x509"
	"log"
	"os"
)

// Windows' platform verifier does not read SSL_CERT_FILE. The fixture build
// uses Go's verifier with only the temporary CA, without changing host trust.
func init() {
	pem, err := os.ReadFile(os.Getenv("SSL_CERT_FILE"))
	if err != nil {
		log.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		log.Fatal("invalid verification fixture CA")
	}
	x509.SetFallbackRoots(roots)
}
