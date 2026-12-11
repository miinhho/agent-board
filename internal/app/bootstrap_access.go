package app

import (
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"slices"

	"github.com/miinhho/agent-board/internal/platform/vault"
)

// This role belongs to the versioned bootstrap contract, not the legacy CLI.
const bootstrapAccessRole Role = "access"

type bootstrapAccessManifest struct {
	AuthorityID string                    `json:"authority_id"`
	Database    *bootstrapSQLite          `json:"database"`
	Address     *string                   `json:"address"`
	CA          *string                   `json:"ca"`
	Clients     map[Role]bootstrapKeyPair `json:"clients"`
}

type bootstrapAccessPlan struct {
	authorityID string
	database    string
	remote      *bootstrapAccessRemotePlan
}

type bootstrapAccessRemotePlan struct {
	target, serverName, ca string
	clients                map[Role]bootstrapKeyPair
}

type bootstrapAccessReady struct {
	authorityID string
	database    string
	target      string
	clients     map[Role]*tls.Config
}

func (m bootstrapAccessManifest) plan(dir string, roles []string, listener *bootstrapKeyPair) (bootstrapAccessPlan, error) {
	if !validBootstrapHexID(m.AuthorityID) {
		return bootstrapAccessPlan{}, fmt.Errorf("%w: access.authority_id", errBootstrapManifest)
	}
	if slices.Contains(roles, string(bootstrapAccessRole)) {
		if m.Database == nil || m.Address != nil || m.CA != nil || m.Clients != nil {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: selected Access requires a SQLite database and no split-client settings", errBootstrapManifest)
		}
		database, err := m.Database.plan(dir, bootstrapAccessRole)
		if err != nil {
			return bootstrapAccessPlan{}, err
		}
		return bootstrapAccessPlan{authorityID: m.AuthorityID, database: database}, nil
	}
	if m.Address == nil || m.CA == nil {
		return bootstrapAccessPlan{}, fmt.Errorf("%w: split Access requires an explicit address and CA", errBootstrapManifest)
	}
	target, secure, err := peerTarget(*m.Address)
	if m.Database != nil || err != nil || !secure || !validBootstrapFilePath(*m.CA) || len(m.Clients) != len(roles) {
		return bootstrapAccessPlan{}, fmt.Errorf("%w: split Access requires a TLS address, CA and one client key pair per selected role", errBootstrapManifest)
	}
	seen := make(map[vault.EntryID]bool, len(roles)+1)
	if listener != nil {
		seen[listener.KeyRef.ID] = true
	}
	for _, name := range roles {
		role := Role(name)
		client := m.Clients[role]
		if !client.plan(dir, vault.TLSPrivateKey) || seen[client.KeyRef.ID] {
			return bootstrapAccessPlan{}, fmt.Errorf("%w: access.clients.%s requires a distinct client key pair", errBootstrapManifest, role)
		}
		seen[client.KeyRef.ID] = true
		m.Clients[role] = client
	}
	host, _, _ := net.SplitHostPort(target)
	return bootstrapAccessPlan{authorityID: m.AuthorityID, remote: &bootstrapAccessRemotePlan{
		target: target, serverName: host, ca: resolvePath(dir, *m.CA), clients: m.Clients,
	}}, nil
}

func (p bootstrapAccessPlan) preflight(snapshot *vault.Snapshot, roles []string, in bootstrapInputs, listener *tls.Config) (bootstrapAccessReady, error) {
	ready := bootstrapAccessReady{authorityID: p.authorityID, database: p.database}
	if p.remote == nil {
		return ready, nil
	}
	roots, err := bootstrapRoots(in.accessCA)
	if err != nil {
		return bootstrapAccessReady{}, fmt.Errorf("access CA: %w", err)
	}
	ready.target = p.remote.target
	ready.clients = make(map[Role]*tls.Config, len(roles))
	keys := make([]crypto.PublicKey, 0, len(roles)+1)
	if listener != nil {
		keys = append(keys, listener.Certificates[0].Leaf.PublicKey)
	}
	for _, name := range roles {
		role := Role(name)
		cert, err := bootstrapCertificate(snapshot, p.remote.clients[role], in.accessCerts[role], x509.ExtKeyUsageClientAuth)
		if err != nil {
			return bootstrapAccessReady{}, fmt.Errorf("access client TLS for %s: %w", role, err)
		}
		key, ok := cert.Leaf.PublicKey.(interface{ Equal(crypto.PublicKey) bool })
		if !ok {
			return bootstrapAccessReady{}, fmt.Errorf("access client TLS for %s: unsupported client identity key", role)
		}
		if slices.ContainsFunc(keys, key.Equal) {
			return bootstrapAccessReady{}, fmt.Errorf("access client TLS for %s: client identity is reused", role)
		}
		keys = append(keys, key)
		ready.clients[role] = &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: roots, ServerName: p.remote.serverName, MinVersion: tls.VersionTLS12}
	}
	return ready, nil
}
