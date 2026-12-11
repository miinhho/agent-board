package config

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

var bootstrapDatabaseRoles = [...]Role{Access, Inbox, Workspace, Execution, Gateway}

func (m *bootstrapManifest) databasePlans(dir string) (map[Role]bootstrapDatabasePlan, error) {
	databases := make(map[Role]bootstrapDatabasePlan, len(m.Roles))
	for _, name := range m.Roles {
		role := Role(name)
		var spec bootstrapDatabase
		switch role {
		case Access:
			spec = *m.Access.Database // The Access plan already requires this section.
		case Inbox:
			spec = m.Inbox.Database
		case Workspace:
			spec = m.Workspace.Database
		case Execution:
			spec = m.Execution.Database
		case Gateway:
			spec = m.Gateway.Database
		default:
			continue
		}
		plan, err := spec.plan(dir, role)
		if err != nil {
			return nil, err
		}
		if plan.server != nil {
			for _, prior := range databases {
				if prior.server != nil && plan.server.destination.sameDatabase(prior.server.destination) {
					return nil, fmt.Errorf("%w: selected roles require separate server databases", errBootstrapManifest)
				}
			}
		}
		databases[role] = plan
	}
	return databases, nil
}

func prepareManifestDatabases(inputs map[Role]bootstrapDatabasePlan, plan *Deployment, keys *bootstrapTLSKeys) error {
	plan.Databases = make(map[Role]Database, len(inputs))
	plan.Roles = make([]Role, 0, len(inputs))
	for _, role := range bootstrapDatabaseRoles {
		if db, selected := inputs[role]; selected {
			ready, err := db.preflight(keys)
			if err != nil {
				return err
			}
			plan.Databases[role] = ready
			plan.Roles = append(plan.Roles, role)
		}
	}
	return nil
}

func (d bootstrapDatabaseDestination) sameDatabase(other bootstrapDatabaseDestination) bool {
	if d.Driver != other.Driver || d.Target.Port != other.Target.Port || !strings.EqualFold(d.Target.Host, other.Target.Host) {
		return false
	}
	if d.Driver == "mysql" {
		return strings.EqualFold(d.Target.Database, other.Target.Database)
	}
	return d.Target.Database == other.Target.Database
}

type bootstrapDatabase struct {
	Driver  string                   `json:"driver"`
	DataDir string                   `json:"data_dir"`
	Server  *bootstrapServerDatabase `json:"server"`
}

type bootstrapServerDatabase struct {
	Target       bootstrapDatabaseTarget `json:"target"`
	CA           string                  `json:"ca"`
	PasswordFile string                  `json:"password_file"`
	ClientTLS    *bootstrapKeyPair       `json:"client_tls"`
}

type bootstrapDatabaseTarget struct {
	Host     string `json:"host"`
	Port     uint16 `json:"port"`
	User     string `json:"user"`
	Database string `json:"database"`
	TLSName  string `json:"tls_name"`
}

type bootstrapDatabaseDestination struct {
	Driver string                  `json:"driver"`
	Role   Role                    `json:"role"`
	Target bootstrapDatabaseTarget `json:"target"`
}

type bootstrapDatabasePassword struct {
	Version     uint                         `json:"version"`
	Destination bootstrapDatabaseDestination `json:"destination"`
	Password    string                       `json:"password"`
}

type bootstrapDatabaseClientKey struct {
	Version     uint                         `json:"version"`
	Destination bootstrapDatabaseDestination `json:"destination"`
	KeyPEM      []byte                       `json:"key_pem"`
}

type bootstrapDatabasePlan struct {
	sqlite string
	server *bootstrapServerDatabasePlan
}

type bootstrapServerDatabasePlan struct {
	destination      bootstrapDatabaseDestination
	ca, passwordFile string
	clientTLS        *bootstrapKeyPair
}

func (d bootstrapDatabase) plan(dir string, role Role) (bootstrapDatabasePlan, error) {
	if d.Server == nil {
		if d.Driver != "sqlite" || !validBootstrapFilePath(d.DataDir) {
			return bootstrapDatabasePlan{}, fmt.Errorf("%w: %s.database requires SQLite and data_dir", errBootstrapManifest, role)
		}
		return bootstrapDatabasePlan{sqlite: filepath.Join(resolvePath(dir, d.DataDir), string(role)+".sqlite")}, nil
	}
	s := *d.Server
	if (d.Driver != "mysql" && d.Driver != "postgres") || d.DataDir != "" || !validBootstrapFilePath(s.CA) ||
		!resolveBootstrapFile(dir, &s.PasswordFile) ||
		s.ClientTLS != nil && !s.ClientTLS.plan(dir) {
		return bootstrapDatabasePlan{}, fmt.Errorf("%w: %s.database requires an explicit server target, trust and credential files", errBootstrapManifest, role)
	}
	return bootstrapDatabasePlan{server: &bootstrapServerDatabasePlan{
		destination: bootstrapDatabaseDestination{Driver: d.Driver, Role: role, Target: s.Target},
		ca:          resolvePath(dir, s.CA), passwordFile: s.PasswordFile, clientTLS: s.ClientTLS,
	}}, nil
}

func (d bootstrapDatabasePlan) preflight(keys *bootstrapTLSKeys) (Database, error) {
	if d.server == nil {
		return Database{SQLite: d.sqlite}, nil
	}
	prepared, err := d.server.preflight(keys)
	if err != nil {
		return Database{}, fmt.Errorf("%s.database: %w", d.server.destination.Role, err)
	}
	connector, err := prepared.Connector()
	if err != nil {
		return Database{}, err
	}
	return Database{Server: &connector}, nil
}

func (s *bootstrapServerDatabasePlan) preflight(keys *bootstrapTLSKeys) (*serverdb.Prepared, error) {
	roots, err := bootstrapRoots(s.ca)
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	raw, err := ReadFile(s.passwordFile, maxCredentialBytes)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var password bootstrapDatabasePassword
	if !DecodeDeploymentJSON(raw, &password) || password.Version != 1 || password.Destination != s.destination {
		return nil, fmt.Errorf("database password does not match the selected destination")
	}
	var certificate *tls.Certificate
	if s.clientTLS != nil {
		certificate, err = s.clientCertificate(keys)
		if err != nil {
			return nil, err
		}
	}
	target := &s.destination.Target
	return serverdb.Prepare(serverdb.ExplicitConfig{
		Driver: s.destination.Driver, Host: target.Host, Port: target.Port, User: target.User,
		Password: password.Password, Database: target.Database, TLSName: target.TLSName, Roots: roots, ClientIdentity: certificate,
	})
}

func (s *bootstrapServerDatabasePlan) clientCertificate(keys *bootstrapTLSKeys) (*tls.Certificate, error) {
	raw, err := ReadFile(s.clientTLS.KeyFile, maxCredentialBytes)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var key bootstrapDatabaseClientKey
	if !DecodeDeploymentJSON(raw, &key) || key.Version != 1 || key.Destination != s.destination {
		clear(key.KeyPEM)
		return nil, fmt.Errorf("database client key does not match the selected destination")
	}
	defer clear(key.KeyPEM)
	cert, err := bootstrapCertificateWithKey(s.clientTLS.Cert, key.KeyPEM, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	if err := keys.add(cert.Leaf); err != nil {
		return nil, err
	}
	return &cert, nil
}
