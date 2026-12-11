package app

import (
	"crypto/tls"
	"crypto/x509"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
)

const (
	listenerKeyFile        = configtest.ListenerKeyFile
	accessKeyFile          = configtest.AccessKeyFile
	workspaceAccessKeyFile = configtest.WorkspaceAccessKeyFile
	testAuthorityID        = configtest.TestAuthorityID
)

var (
	writeBootstrapFiles         = configtest.WriteBootstrapFiles
	bootstrapTestCertificate    = configtest.BootstrapTestCertificate
	bootstrapTestCertificatePEM = configtest.BootstrapTestCertificatePEM
	bootstrapTestKey            = configtest.BootstrapTestKey
)

func bootstrapStatePath(t *testing.T, root, name string) string {
	t.Helper()
	path := filepath.Join(root, name, name+".sqlite")
	lock, err := sqlitestate.Hold(path)
	mustWork(t, err)
	mustWork(t, lock.Close())
	return path
}

type (
	serviceSettings           = config.ServiceSettings
	principalSettings         = config.PrincipalSettings
	credentialSettings        = config.CredentialSettings
	namespaceSettings         = config.NamespaceSettings
	mcpRoute                  = mcphttp.Route
	a2aRoute                  = a2ahttp.Route
	tlsFiles                  = config.TLSFiles
	gatewaySettings           = config.GatewaySettings
	workspaceSettings         = config.WorkspaceSettings
	inboxSettings             = config.InboxSettings
	executionSettings         = config.ExecutionSettings
	workload                  = config.Workload
	databaseSettings          = config.DatabaseSettings
	approvedCommandPolicy     = config.ApprovedCommandPolicy
	remoteCommandSettings     = config.RemoteCommandSettings
	workspaceCommandSettings  = config.WorkspaceCommandSettings
	a2aOperatorSettings       = a2ahttp.OperatorSettings
	a2aFixtureSettings        = a2ahttp.FixtureSettings
	registeredRuntimeSettings = config.RegisteredRuntimeSettings
)

const (
	providerKeyFile    = "provider-key.json"
	providerFixtureKey = "synthetic-provider-key-never-log"
)

func bootstrapVerifyPeerLeaf(leaf *x509.Certificate) func(tls.ConnectionState) error {
	return config.VerifyPeerLeaf(leaf)
}
