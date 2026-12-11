package manifest

import "github.com/miinhho/agent-board/internal/app/config/configtest"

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
	mustWork                    = configtest.MustWork
)
