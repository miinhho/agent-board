package app

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/platform/vault"
)

var bootstrapDatabaseRoles = [...]Role{Inbox, Workspace, Execution, Gateway}

func (m *bootstrapManifest) databasePlans(dir string) (map[Role]bootstrapDatabasePlan, error) {
	var databases map[Role]bootstrapDatabasePlan
	for _, name := range m.Roles {
		role := Role(name)
		var spec bootstrapDatabase
		switch role {
		case Inbox:
			spec = m.Inbox.Database
		case Workspace:
			spec = m.Workspace.Database
			if spec.Server != nil && m.Workspace.CreateLimits == nil {
				return nil, fmt.Errorf("%w: server storage requires managed Workspace", errBootstrapManifest)
			}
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

func (p bootstrapPlan) prepareDatabases(snapshot bootstrapSecretResolver, inputs map[Role]bootstrapDatabaseInputs, keys *bootstrapTLSKeys) (map[Role]bootstrapDatabaseReady, error) {
	if len(p.databases) == 0 {
		return nil, nil
	}
	result := make(map[Role]bootstrapDatabaseReady, len(p.databases))
	for _, role := range bootstrapDatabaseRoles {
		if plan, selected := p.databases[role]; selected {
			ready, err := plan.preflight(snapshot, inputs[role], keys)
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
	Target      bootstrapDatabaseTarget `json:"target"`
	CA          string                  `json:"ca"`
	PasswordRef vault.Ref               `json:"password_ref"`
	ClientTLS   *bootstrapKeyPair       `json:"client_tls"`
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

type bootstrapDatabaseInputs struct{ ca, cert io.Reader }

type bootstrapDatabaseReady struct {
	sqlite string
	server *serverdb.Prepared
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
		!validBootstrapRef(s.PasswordRef, vault.DatabasePassword) ||
		s.ClientTLS != nil && !s.ClientTLS.plan(dir, vault.DatabaseClientKey) {
		return bootstrapDatabasePlan{}, fmt.Errorf("%w: %s.database requires an explicit server target, trust and typed credential references", errBootstrapManifest, role)
	}
	s.CA = resolvePath(dir, s.CA)
	return bootstrapDatabasePlan{server: &bootstrapServerDatabasePlan{
		bootstrapServerDatabase: s,
		destination:             bootstrapDatabaseDestination{Driver: d.Driver, Role: role, Target: s.Target},
	}}, nil
}

func (d bootstrapDatabasePlan) preflight(snapshot bootstrapSecretResolver, in bootstrapDatabaseInputs, keys *bootstrapTLSKeys) (bootstrapDatabaseReady, error) {
	if d.server == nil {
		return bootstrapDatabaseReady{sqlite: d.sqlite}, nil
	}
	prepared, err := d.server.preflight(snapshot, in, keys)
	if err != nil {
		return bootstrapDatabaseReady{}, fmt.Errorf("%s.database: %w", d.server.destination.Role, err)
	}
	return bootstrapDatabaseReady{server: prepared}, nil
}

func (s bootstrapServerDatabasePlan) preflight(snapshot bootstrapSecretResolver, in bootstrapDatabaseInputs, keys *bootstrapTLSKeys) (*serverdb.Prepared, error) {
	roots, err := bootstrapRoots(in.ca)
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	raw, err := snapshot.Resolve(s.PasswordRef)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var password bootstrapDatabasePassword
	if !decodeBootstrapJSON(raw, &password) || password.Version != 1 || password.Destination != s.destination {
		return nil, fmt.Errorf("database password does not match the selected destination")
	}
	var certificate *tls.Certificate
	if s.ClientTLS != nil {
		certificate, err = s.clientCertificate(snapshot, in.cert, keys)
		if err != nil {
			return nil, err
		}
	}
	return serverdb.Prepare(serverdb.ExplicitConfig{
		Driver: s.destination.Driver, Host: s.Target.Host, Port: s.Target.Port, User: s.Target.User,
		Password: password.Password, Database: s.Target.Database, TLSName: s.Target.TLSName, Roots: roots, ClientIdentity: certificate,
	})
}

func (s bootstrapServerDatabasePlan) clientCertificate(snapshot bootstrapSecretResolver, in io.Reader, keys *bootstrapTLSKeys) (*tls.Certificate, error) {
	raw, err := snapshot.Resolve(s.ClientTLS.KeyRef)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var key bootstrapDatabaseClientKey
	if !decodeBootstrapJSON(raw, &key) || key.Version != 1 || key.Destination != s.destination {
		clear(key.KeyPEM)
		return nil, fmt.Errorf("database client key does not match the selected destination")
	}
	defer clear(key.KeyPEM)
	cert, err := bootstrapCertificateWithKey(in, key.KeyPEM, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	if err := keys.add(cert.Leaf); err != nil {
		return nil, err
	}
	return &cert, nil
}

func (d bootstrapDatabasePlan) publicFiles(files []bootstrapPublicFile) []bootstrapPublicFile {
	if d.server == nil {
		return files
	}
	s := d.server
	prefix := string(s.destination.Role) + ".database."
	files = append(files, bootstrapPublicFile{prefix + "ca", s.CA})
	if s.ClientTLS != nil {
		files = append(files, bootstrapPublicFile{prefix + "client.cert", s.ClientTLS.Cert})
	}
	return files
}

func bootstrapDatabasePublicSlot(slot string) (Role, bool, bool) {
	name, kind, _ := strings.Cut(slot, ".database.")
	role := Role(name)
	switch role {
	case Inbox, Workspace, Execution, Gateway:
		return role, kind == "client.cert", kind == "ca" || kind == "client.cert"
	default:
		return "", false, false
	}
}
