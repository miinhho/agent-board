package app

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"github.com/miinhho/agent-board/internal/app/config"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

var bootstrapDatabaseRoles = [...]Role{bootstrapAccessRole, Inbox, Workspace, Execution, Gateway}

func (m *bootstrapManifest) databasePlans(dir string) (map[Role]bootstrapDatabasePlan, error) {
	var databases map[Role]bootstrapDatabasePlan
	for _, name := range m.Roles {
		role := Role(name)
		var spec bootstrapDatabase
		switch role {
		case bootstrapAccessRole:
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
		if databases == nil {
			databases = make(map[Role]bootstrapDatabasePlan, len(m.Roles))
		}
		databases[role] = plan
	}
	return databases, nil
}

func (p bootstrapPlan) prepareDatabases(keys *bootstrapTLSKeys) (map[Role]bootstrapDatabaseReady, error) {
	if len(p.databases) == 0 {
		return nil, nil
	}
	result := make(map[Role]bootstrapDatabaseReady, len(p.databases))
	for _, role := range bootstrapDatabaseRoles {
		if plan, selected := p.databases[role]; selected {
			ready, err := plan.preflight(keys)
			if err != nil {
				return nil, err
			}
			result[role] = ready
		}
	}
	return result, nil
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
	bootstrapServerDatabase
	destination bootstrapDatabaseDestination
}

type bootstrapDatabaseReady struct {
	sqlite string
	server *serverdb.Connector
}

func (d bootstrapDatabasePlan) selected() bool  { return d.sqlite != "" || d.server != nil }
func (d bootstrapDatabaseReady) selected() bool { return d.sqlite != "" || d.server != nil }

func (d bootstrapDatabase) plan(dir string, role Role) (bootstrapDatabasePlan, error) {
	if d.Server == nil {
		path, err := (bootstrapSQLite{Driver: d.Driver, DataDir: d.DataDir}).plan(dir, role)
		return bootstrapDatabasePlan{sqlite: path}, err
	}
	s := *d.Server
	if (d.Driver != "mysql" && d.Driver != "postgres") || d.DataDir != "" || !validBootstrapFilePath(s.CA) ||
		!resolveBootstrapFile(dir, &s.PasswordFile) ||
		s.ClientTLS != nil && !s.ClientTLS.plan(dir) {
		return bootstrapDatabasePlan{}, fmt.Errorf("%w: %s.database requires an explicit server target, trust and credential files", errBootstrapManifest, role)
	}
	s.CA = resolvePath(dir, s.CA)
	return bootstrapDatabasePlan{server: &bootstrapServerDatabasePlan{
		bootstrapServerDatabase: s,
		destination:             bootstrapDatabaseDestination{Driver: d.Driver, Role: role, Target: s.Target},
	}}, nil
}

func (d bootstrapDatabasePlan) preflight(keys *bootstrapTLSKeys) (bootstrapDatabaseReady, error) {
	if d.server == nil {
		return bootstrapDatabaseReady{sqlite: d.sqlite}, nil
	}
	prepared, err := d.server.preflight(keys)
	if err != nil {
		return bootstrapDatabaseReady{}, fmt.Errorf("%s.database: %w", d.server.destination.Role, err)
	}
	connector, err := prepared.Connector()
	if err != nil {
		return bootstrapDatabaseReady{}, err
	}
	return bootstrapDatabaseReady{server: &connector}, nil
}

func (s bootstrapServerDatabasePlan) preflight(keys *bootstrapTLSKeys) (*serverdb.Prepared, error) {
	roots, err := bootstrapRoots(s.CA)
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	raw, err := config.ReadFile(s.PasswordFile, maxCredentialBytes)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var password bootstrapDatabasePassword
	if !config.DecodeDeploymentJSON(raw, &password) || password.Version != 1 || password.Destination != s.destination {
		return nil, fmt.Errorf("database password does not match the selected destination")
	}
	var certificate *tls.Certificate
	if s.ClientTLS != nil {
		certificate, err = s.clientCertificate(keys)
		if err != nil {
			return nil, err
		}
	}
	return serverdb.Prepare(serverdb.ExplicitConfig{
		Driver: s.destination.Driver, Host: s.Target.Host, Port: s.Target.Port, User: s.Target.User,
		Password: password.Password, Database: s.Target.Database, TLSName: s.Target.TLSName, Roots: roots, ClientIdentity: certificate,
	})
}

func (s bootstrapServerDatabasePlan) clientCertificate(keys *bootstrapTLSKeys) (*tls.Certificate, error) {
	raw, err := config.ReadFile(s.ClientTLS.KeyFile, maxCredentialBytes)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var key bootstrapDatabaseClientKey
	if !config.DecodeDeploymentJSON(raw, &key) || key.Version != 1 || key.Destination != s.destination {
		clear(key.KeyPEM)
		return nil, fmt.Errorf("database client key does not match the selected destination")
	}
	defer clear(key.KeyPEM)
	cert, err := bootstrapCertificateWithKey(s.ClientTLS.Cert, key.KeyPEM, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	if err := keys.add(cert.Leaf); err != nil {
		return nil, err
	}
	return &cert, nil
}
