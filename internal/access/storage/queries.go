package storage

import (
	"context"
	"database/sql"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/storage/internal/sqlitegen"
)

// queryConn is implemented by a transaction, pool, or pinned schema session.
type queryConn = sqlitegen.DBTX

// querySet binds the private sqlc packages once per engine. Conversions are
// confined to the adapter; services consume only Access authority records.
type querySet struct {
	AssignmentRole            func(ctx context.Context, db queryConn, arg sqlitegen.AssignmentRoleParams) (string, error)
	AssignmentsForCaller      func(ctx context.Context, db queryConn, arg sqlitegen.AssignmentsForCallerParams) ([]access.Assignment, error)
	AuditEvent                func(ctx context.Context, db queryConn, arg sqlitegen.AuditEventParams) (access.AuditEvent, error)
	AuditEvents               func(ctx context.Context, db queryConn, arg sqlitegen.AuditEventsParams) ([]access.AuditEvent, error)
	AuthorityID               func(ctx context.Context, db queryConn) (string, error)
	BootstrapRequest          func(ctx context.Context, db queryConn) (string, error)
	BootstrapVerifier         func(ctx context.Context, db queryConn, arg sqlitegen.BootstrapVerifierParams) ([]byte, error)
	Credential                func(ctx context.Context, db queryConn, arg sqlitegen.CredentialParams) (access.CredentialMetadata, error)
	CredentialCaller          func(ctx context.Context, db queryConn, arg sqlitegen.CredentialCallerParams) (callerResult, error)
	DeleteAssignment          func(ctx context.Context, db queryConn, arg sqlitegen.DeleteAssignmentParams) error
	DisablePrincipal          func(ctx context.Context, db queryConn, arg sqlitegen.DisablePrincipalParams) error
	EnabledAssignment         func(ctx context.Context, db queryConn, arg sqlitegen.EnabledAssignmentParams) (string, error)
	EnabledWorkloads          func(ctx context.Context, db queryConn, arg sqlitegen.EnabledWorkloadsParams) ([]string, error)
	FirstAuditIsOnlyBootstrap func(ctx context.Context, db queryConn, arg sqlitegen.FirstAuditIsOnlyBootstrapParams) (access.AuditEvent, error)
	HasAuthorityRecords       func(ctx context.Context, db queryConn) (bool, error)
	InsertAssignment          func(ctx context.Context, db queryConn, arg sqlitegen.InsertAssignmentParams) error
	InsertAudit               func(ctx context.Context, db queryConn, arg sqlitegen.InsertAuditParams) error
	InsertCredential          func(ctx context.Context, db queryConn, arg sqlitegen.InsertCredentialParams) error
	InsertNamespace           func(ctx context.Context, db queryConn, arg sqlitegen.InsertNamespaceParams) error
	InsertPrincipal           func(ctx context.Context, db queryConn, arg sqlitegen.InsertPrincipalParams) error
	LastAuditSequence         func(ctx context.Context, db queryConn) (int64, error)
	Namespace                 func(ctx context.Context, db queryConn, arg sqlitegen.NamespaceParams) (string, error)
	NamespaceAssignments      func(ctx context.Context, db queryConn, arg sqlitegen.NamespaceAssignmentsParams) ([]access.Assignment, error)
	NamespacePrincipals       func(ctx context.Context, db queryConn, arg sqlitegen.NamespacePrincipalsParams) ([]access.PrincipalMetadata, error)
	Namespaces                func(ctx context.Context, db queryConn, arg sqlitegen.NamespacesParams) ([]string, error)
	Principal                 func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalParams) (access.PrincipalMetadata, error)
	PrincipalAssignments      func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalAssignmentsParams) ([]access.Assignment, error)
	PrincipalCredentials      func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalCredentialsParams) ([]access.CredentialMetadata, error)
	Principals                func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalsParams) ([]access.PrincipalMetadata, error)
	PushCredentialExpiry      func(ctx context.Context, db queryConn, arg sqlitegen.PushCredentialExpiryParams) (sql.NullInt64, error)
	RecordBootstrap           func(ctx context.Context, db queryConn, arg sqlitegen.RecordBootstrapParams) error
	RevokeCredential          func(ctx context.Context, db queryConn, arg sqlitegen.RevokeCredentialParams) error
	SetAdmin                  func(ctx context.Context, db queryConn, arg sqlitegen.SetAdminParams) error
	UpdateAssignment          func(ctx context.Context, db queryConn, arg sqlitegen.UpdateAssignmentParams) error
	UsableAdmin               func(ctx context.Context, db queryConn) (string, error)
	InsertAuthority           func(context.Context, queryConn, string) error
	LockAuthority             func(context.Context, queryConn) (string, error)
}
