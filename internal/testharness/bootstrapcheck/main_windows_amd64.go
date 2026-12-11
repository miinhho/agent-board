//go:build windows_bootstrap_fixture

package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"time"

	"filippo.io/age"
	"github.com/miinhho/agent-board/internal/platform/vault"
	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"
)

var binding = vault.Binding{ScopeID: "windows-role-custody", Roles: []string{"access", "inbox"}}

const listenerKey = vault.EntryID("0123456789abcdef0123456789abcdef")

func main() {
	if err := run(os.Args[1:]); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "fixture actor did not complete its assigned operation")
		os.Exit(1)
	}
	if _, err := fmt.Fprintln(os.Stdout, "fixture-actor-ok"); err != nil {
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) != 3 || !filepath.IsAbs(args[1]) || filepath.Clean(args[1]) != args[1] ||
		!strings.HasPrefix(filepath.Base(args[1]), "ABW-") || (args[2] != "A" && args[2] != "B") {
		return errors.New("invalid fixture operation")
	}
	operation, root, revision := args[0], args[1], args[2]
	key := filepath.Join(root, "key", revision, "identity.age")
	public := filepath.Join(root, "recipients", revision+".txt")
	cipher := filepath.Join(root, "cipher", revision, "vault.age")
	cert := filepath.Join(root, "certs", revision+".pem")
	scratch := filepath.Join(root, "provisioner", revision+".pem")
	switch operation {
	case "registry-read", "registry-deny-read", "registry-deny-write":
		return verifyRegistryAccess(root, revision, operation)
	case "key-deny-read", "bundle-deny-write":
		path, rights := key, os.O_RDONLY
		if operation == "bundle-deny-write" {
			path, rights = cipher, os.O_WRONLY
		}
		file, err := os.OpenFile(path, rights, 0600)
		if err == nil {
			_ = file.Close()
		}
		if !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
			return errors.New("fixture did not observe a proven filesystem access denial")
		}
		return nil
	case "custodian-stage":
		if err := os.Mkdir(filepath.Dir(key), 0700); err != nil {
			return err
		}
		id, err := age.GenerateX25519Identity()
		if err != nil {
			return err
		}
		private := []byte(id.String() + "\n")
		defer clear(private)
		if err := writeNew(key, private); err != nil {
			return err
		}
		return writeNew(public, []byte(id.Recipient().String()))
	case "custodian-crlf", "custodian-lf", "custodian-other-key":
		input := key
		if operation == "custodian-other-key" {
			other := "A"
			if revision == "A" {
				other = "B"
			}
			input = filepath.Join(root, "key", other, "identity.age")
		}
		data, err := os.ReadFile(input)
		if err != nil {
			return err
		}
		defer clear(data)
		line := strings.TrimRight(string(data), "\r\n")
		if _, err := age.ParseX25519Identity(line); err != nil {
			return err
		}
		end := "\n"
		if operation == "custodian-crlf" {
			end = "\r\n"
		}
		next := []byte(line + end)
		defer clear(next)
		return replaceInPlace(key, func(f *os.File) error { _, err := f.Write(next); return err })
	case "provisioner-stage":
		if err := os.Mkdir(filepath.Dir(cipher), 0700); err != nil {
			return err
		}
		certPEM, keyPEM, err := newListener()
		if err != nil {
			return err
		}
		defer clear(keyPEM)
		if err := writeNew(cert, certPEM); err != nil {
			return err
		}
		if err := writeNew(scratch, keyPEM); err != nil {
			return err
		}
		generation := uint64(1)
		if revision == "B" {
			generation = 2
		}
		return createCipher(cipher, public, keyPEM, generation)
	case "provisioner-replace", "provisioner-other-recipient":
		keyPEM, err := os.ReadFile(scratch)
		if err != nil {
			return err
		}
		defer clear(keyPEM)
		if operation == "provisioner-other-recipient" {
			other := "A"
			if revision == "A" {
				other = "B"
			}
			public = filepath.Join(root, "recipients", other+".txt")
		}
		return replaceInPlace(cipher, func(f *os.File) error { return seal(f, public, keyPEM, 3) })
	case "control-stage", "control-replacement":
		src, err := os.Open(cipher)
		if err != nil {
			return err
		}
		defer func() { _ = src.Close() }()
		identity, err := os.Open(key)
		if err != nil {
			return err
		}
		defer func() { _ = identity.Close() }()
		snapshot, err := vault.ReadX25519(src, identity, binding)
		if err != nil {
			return err
		}
		want := uint64(1)
		if revision == "B" {
			want = 2
		}
		if operation == "control-replacement" {
			want = 3
		}
		if snapshot.Metadata().Generation != want {
			return errors.New("unexpected fixture generation")
		}
		private, err := snapshot.Resolve(vault.Ref{ID: listenerKey, Type: vault.TLSPrivateKey})
		if err != nil {
			return err
		}
		defer clear(private)
		certificate, err := os.ReadFile(cert)
		if err != nil {
			return err
		}
		_, err = tls.X509KeyPair(certificate, private)
		return err
	default:
		return errors.New("unknown fixture operation")
	}
}

func verifyRegistryAccess(root, revision, operation string) error {
	name, err := os.ReadFile(filepath.Join(root, "daemon-"+revision+".sid"))
	if err != nil {
		return err
	}
	sid, err := windows.StringToSid(string(name))
	if err != nil || sid.String() != string(name) {
		return errors.New("invalid fixture daemon SID")
	}
	rights := uint32(registry.QUERY_VALUE)
	if operation == "registry-deny-write" {
		rights = registry.SET_VALUE
	}
	key, err := registry.OpenKey(registry.LOCAL_MACHINE, `SOFTWARE\AgentBoard\Bootstrap\`+sid.String(), rights|registry.WOW64_64KEY)
	if operation != "registry-read" {
		if err == nil {
			_ = key.Close()
		}
		if !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
			return errors.New("fixture did not observe a proven registry access denial")
		}
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = key.Close() }()
	data, _, err := key.GetBinaryValue("Active")
	defer clear(data)
	if err != nil || len(data) == 0 {
		return errors.New("fixture did not read its active enrollment")
	}
	return nil
}

func newListener() ([]byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	private, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	defer clear(private)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: private}), nil
}

func writeNew(path string, content []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = file.Write(content)
	return errors.Join(err, file.Close())
}

func createCipher(path, recipient string, key []byte, generation uint64) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	return errors.Join(seal(file, recipient, key, generation), file.Close())
}

func seal(file *os.File, public string, key []byte, generation uint64) error {
	encoded, err := os.ReadFile(public)
	if err != nil {
		return err
	}
	recipient, err := age.ParseX25519Recipient(string(encoded))
	if err != nil {
		return err
	}
	snapshot, err := vault.NewSnapshot(binding, generation, map[vault.EntryID]vault.Entry{
		listenerKey: {Type: vault.TLSPrivateKey, Value: key},
	})
	if err != nil {
		return err
	}
	return vault.SealX25519(file, snapshot, recipient)
}

func replaceInPlace(path string, write func(*os.File) error) error {
	before, err := os.Stat(path)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if err := errors.Join(write(file), file.Close()); err != nil {
		return err
	}
	after, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(before, after) {
		return errors.New("fixture rewrite changed the file ID")
	}
	return nil
}
