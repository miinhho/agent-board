package manifest

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/internal/input"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

var bootstrapDatabaseRoles = [...]config.Role{config.Access, config.Inbox, config.Workspace, config.Execution, config.Gateway}

func (m *bootstrapManifest) databasePlans(dir string) (map[config.Role]bootstrapDatabasePlan, error) {
	databases := make(map[config.Role]bootstrapDatabasePlan, len(m.Roles))
	for _, name := range m.Roles {
		role := config.Role(name)
		var spec bootstrapDatabase
		switch role {
		case config.Access:
			spec = *m.Access.Database // The Access plan already requires this section.
		case config.Inbox:
			spec = m.Inbox.Database
		case config.Workspace:
			spec = m.Workspace.Database
		case config.Execution:
			spec = m.Execution.Database
		case config.Gateway:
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

func prepareManifestDatabases(inputs map[config.Role]bootstrapDatabasePlan, plan *config.Deployment, keys *bootstrapTLSKeys) error {
	plan.Databases = make(map[config.Role]config.Database, len(inputs))
	plan.Roles = make([]config.Role, 0, len(inputs))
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
	Role   config.Role             `json:"role"`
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

func (d bootstrapDatabase) plan(dir string, role config.Role) (bootstrapDatabasePlan, error) {
	if d.Server == nil {
		if d.Driver != "sqlite" || !validBootstrapFilePath(d.DataDir) {
			return bootstrapDatabasePlan{}, fmt.Errorf("%w: %s.database requires SQLite and data_dir", errBootstrapManifest, role)
		}
		return bootstrapDatabasePlan{sqlite: filepath.Join(input.ResolvePath(dir, d.DataDir), string(role)+".sqlite")}, nil
	}
	s := *d.Server
	if (d.Driver != "mysql" && d.Driver != "postgres") || d.DataDir != "" || !validBootstrapFilePath(s.CA) ||
		!resolveBootstrapFile(dir, &s.PasswordFile) ||
		s.ClientTLS != nil && !s.ClientTLS.plan(dir) {
		return bootstrapDatabasePlan{}, fmt.Errorf("%w: %s.database requires an explicit server target, trust and credential files", errBootstrapManifest, role)
	}
	return bootstrapDatabasePlan{server: &bootstrapServerDatabasePlan{
		destination: bootstrapDatabaseDestination{Driver: d.Driver, Role: role, Target: s.Target},
		ca:          input.ResolvePath(dir, s.CA), passwordFile: s.PasswordFile, clientTLS: s.ClientTLS,
	}}, nil
}

func (d bootstrapDatabasePlan) preflight(keys *bootstrapTLSKeys) (config.Database, error) {
	if d.server == nil {
		return config.Database{SQLite: d.sqlite}, nil
	}
	prepared, err := d.server.preflight(keys)
	if err != nil {
		return config.Database{}, fmt.Errorf("%s.database: %w", d.server.destination.Role, err)
	}
	connector, err := prepared.Connector()
	if err != nil {
		return config.Database{}, err
	}
	return config.Database{Server: &connector}, nil
}

func (s *bootstrapServerDatabasePlan) preflight(keys *bootstrapTLSKeys) (*serverdb.Prepared, error) {
	if err := serverdb.CheckDriver(s.destination.Driver); err != nil {
		return nil, err
	}
	roots, err := bootstrapRoots(s.ca)
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	raw, err := readFile(s.passwordFile, maxCredentialBytes)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var password bootstrapDatabasePassword
	if !decodeJSON(raw, &password) || password.Version != 1 || password.Destination != s.destination {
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
	raw, err := readFile(s.clientTLS.KeyFile, maxCredentialBytes)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var key bootstrapDatabaseClientKey
	if !decodeJSON(raw, &key) || key.Version != 1 || key.Destination != s.destination {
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
