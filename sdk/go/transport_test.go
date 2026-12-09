package agentboard

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
)

func TestLazyChannelsShareOnlyEquivalentTransportPolicy(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	roots := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	timeout := time.Second
	app, err := New(Config{
		Namespace:  "test",
		Endpoint:   Endpoint{Target: "dns:///never-dial.invalid:443", Token: "owner", TLS: TLS{RootCAPEM: roots}},
		Inbox:      EndpointOverride{TLS: &TLS{RootCAPEM: bytes.Repeat(roots, 2)}, Timeout: &timeout},
		Workspaces: EndpointOverride{TLS: &TLS{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	if n := len(app.pool.channels); n != 0 {
		t.Fatalf("construction created %d channels before use", n)
	}
	ctx := t.Context()
	owner, err := app.Gateway.role.connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	shared, err := app.Inbox.role.connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if shared != owner || owner.GetState() != connectivity.Idle {
		t.Fatal("equivalent trust and identity did not share the same idle channel")
	}
	untrusted, err := app.Workspaces.role.connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	other, err := app.Execution.Worker("another-owner", "run", "attempt").role.connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if untrusted == owner || other == owner || untrusted == other {
		t.Fatal("distinct trust or identity policies shared a logical channel")
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	for _, state := range []connectivity.State{owner.GetState(), untrusted.GetState(), other.GetState()} {
		if state != connectivity.Shutdown {
			t.Fatalf("owned channel is not closed: %v", state)
		}
	}
	if _, err := app.Execution.role.connection(ctx); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("closed board opened a channel: %v", err)
	}
}
