// Command accessfixture starts the real Access receiver against a disposable SQLite store.
package main

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("expected a disposable fixture directory")
	}
	if err := run(os.Args[1]); err != nil {
		log.Fatal(err)
	}
}

func run(dir string) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store, err := access.OpenSQLite(ctx, filepath.Join(dir, "access.sqlite"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	ca := filepath.Join(dir, "ca.pem")
	config, err := loopbackTLS(ca)
	if err != nil {
		return err
	}
	address := "127.0.0.1:0"
	var receiver *accessrpc.Receiver
	start := func() error {
		next, err := accessrpc.NewServer(store, config)
		if err != nil {
			return err
		}
		listener, err := net.Listen("tcp4", address)
		if err != nil {
			return err
		}
		address = listener.Addr().String()
		receiver = next
		go func() {
			if err := next.Serve(listener); err != nil {
				log.Print(err)
			}
		}()
		return nil
	}
	if err := start(); err != nil {
		return err
	}
	defer func() {
		if receiver != nil {
			receiver.Stop()
		}
	}()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	endpoint := net.JoinHostPort("localhost", port)
	admin, affected, err := seed(ctx, store, endpoint, config.Certificates[0].Certificate[0])
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]string{
		"address": endpoint, "authorityId": store.AuthorityID(), "ca": ca,
		"adminToken": admin, "affectedToken": affected,
	}); err != nil {
		return err
	}
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		switch scanner.Text() {
		case "stop":
			if receiver == nil {
				return errors.New("fixture receiver already stopped")
			}
			receiver.Stop()
			receiver = nil
			fmt.Println("stopped")
		case "start":
			if receiver != nil {
				return errors.New("fixture receiver already active")
			}
			if err := start(); err != nil {
				return err
			}
			fmt.Println("started")
		default:
			return errors.New("invalid fixture control")
		}
	}
	return scanner.Err()
}

func seed(ctx context.Context, store *access.Store, endpoint string, cert []byte) (admin, affected string, err error) {
	admin = access.GenerateBearer()
	intent := access.BootstrapIntent{
		AuthorityID:  store.AuthorityID(),
		RequestID:    "fixture-bootstrap",
		CredentialID: "fixture-admin-token",
		Principal:    identity.Principal{Kind: identity.User, SubjectID: "access-reviewer"},
	}
	out, err := store.Bootstrap(ctx, intent, access.BootstrapStageReceipt{
		Intent: intent, BearerDigest: sha256.Sum256([]byte(admin)),
	}, admin)
	if err != nil {
		return "", "", err
	}
	if out.State != access.BootstrapCommitted {
		return "", "", errors.New("fixture bootstrap did not commit")
	}
	root, err := x509.ParseCertificate(cert)
	if err != nil {
		return "", "", err
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots})))
	if err != nil {
		return "", "", err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	client := accessv1.NewAccessManagementServiceClient(conn)
	ctx = metadata.AppendToOutgoingContext(ctx, accessrpc.AuthorityIDHeader, store.AuthorityID(), "authorization", "Bearer "+admin)
	person := &accessv1.PrincipalKey{Kind: accessv1.PrincipalKind_PRINCIPAL_KIND_USER, SubjectId: "alice"}
	workload := &accessv1.PrincipalKey{Kind: accessv1.PrincipalKind_PRINCIPAL_KIND_WORKLOAD, SubjectId: "alice"}
	if _, err := client.CreatePrincipal(ctx, &accessv1.CreatePrincipalRequest{RequestId: "person-alice", Principal: person}); err != nil {
		return "", "", err
	}
	if _, err := client.CreatePrincipal(ctx, &accessv1.CreatePrincipalRequest{RequestId: "workload-alice", Principal: workload}); err != nil {
		return "", "", err
	}
	for _, namespace := range []string{"red", "blue"} {
		if _, err := client.CreateNamespace(ctx, &accessv1.CreateNamespaceRequest{RequestId: "create-" + namespace, Namespace: namespace}); err != nil {
			return "", "", err
		}
		if _, err := client.SetAssignment(ctx, &accessv1.SetAssignmentRequest{
			RequestId: "alice-" + namespace, Principal: person, Namespace: namespace, Role: accessv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR,
		}); err != nil {
			return "", "", err
		}
	}
	if _, err := client.SetAssignment(ctx, &accessv1.SetAssignmentRequest{
		RequestId: "workload-blue", Principal: workload, Namespace: "blue", Role: accessv1.NamespaceRole_NAMESPACE_ROLE_MEMBER,
	}); err != nil {
		return "", "", err
	}
	issued, err := client.IssueCredential(ctx, &accessv1.IssueCredentialRequest{
		RequestId: "alice-first-credential", Principal: person, Label: "incident-cli",
	})
	return admin, issued.GetBearer(), err
}

func loopbackTLS(path string) (*tls.Config, error) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	certificate := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		DNSNames: []string{"localhost"}, BasicConstraintsValid: true, IsCA: true,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, certificate, certificate, public, private)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		return nil, err
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: private}}}, nil
}
