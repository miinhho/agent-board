package storage

import (
	"context"
	"database/sql"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/storage/internal/sqlitegen"
)

var sqliteQueries = querySet{
	AssignmentRole: func(ctx context.Context, db queryConn, arg sqlitegen.AssignmentRoleParams) (string, error) {
		return sqlitegen.New(db).AssignmentRole(ctx, arg)
	},
	AssignmentsForCaller: func(ctx context.Context, db queryConn, arg sqlitegen.AssignmentsForCallerParams) ([]access.Assignment, error) {
		return assignmentRows(sqlitegen.New(db).AssignmentsForCaller(ctx, arg))
	},
	AuditEvent: func(ctx context.Context, db queryConn, arg sqlitegen.AuditEventParams) (access.AuditEvent, error) {
		return auditRecord(sqlitegen.New(db).AuditEvent(ctx, arg))
	},
	AuditEvents: func(ctx context.Context, db queryConn, arg sqlitegen.AuditEventsParams) ([]access.AuditEvent, error) {
		return auditRows(sqlitegen.New(db).AuditEvents(ctx, arg))
	},
	AuthorityID: func(ctx context.Context, db queryConn) (string, error) {
		return sqlitegen.New(db).AuthorityID(ctx)
	},
	BootstrapRequest: func(ctx context.Context, db queryConn) (string, error) {
		return sqlitegen.New(db).BootstrapRequest(ctx)
	},
	BootstrapVerifier: func(ctx context.Context, db queryConn, arg sqlitegen.BootstrapVerifierParams) ([]byte, error) {
		return sqlitegen.New(db).BootstrapVerifier(ctx, arg)
	},
	Credential: func(ctx context.Context, db queryConn, arg sqlitegen.CredentialParams) (access.CredentialMetadata, error) {
		return credentialRecord(sqlitegen.New(db).Credential(ctx, arg))
	},
	CredentialCaller: func(ctx context.Context, db queryConn, arg sqlitegen.CredentialCallerParams) (callerResult, error) {
		return callerRecord(sqlitegen.New(db).CredentialCaller(ctx, arg))
	},
	DeleteAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.DeleteAssignmentParams) error {
		return sqlitegen.New(db).DeleteAssignment(ctx, arg)
	},
	DisablePrincipal: func(ctx context.Context, db queryConn, arg sqlitegen.DisablePrincipalParams) error {
		return sqlitegen.New(db).DisablePrincipal(ctx, arg)
	},
	EnabledAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.EnabledAssignmentParams) (string, error) {
		return sqlitegen.New(db).EnabledAssignment(ctx, arg)
	},
	EnabledWorkloads: func(ctx context.Context, db queryConn, arg sqlitegen.EnabledWorkloadsParams) ([]string, error) {
		return sqlitegen.New(db).EnabledWorkloads(ctx, arg)
	},
	FirstAuditIsOnlyBootstrap: func(ctx context.Context, db queryConn, arg sqlitegen.FirstAuditIsOnlyBootstrapParams) (access.AuditEvent, error) {
		return auditRecord(sqlitegen.New(db).FirstAuditIsOnlyBootstrap(ctx, arg))
	},
	HasAuthorityRecords: func(ctx context.Context, db queryConn) (bool, error) {
		present, err := sqlitegen.New(db).HasAuthorityRecords(ctx)
		return present != 0, err
	},
	InsertAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.InsertAssignmentParams) error {
		return sqlitegen.New(db).InsertAssignment(ctx, arg)
	},
	InsertAudit: func(ctx context.Context, db queryConn, arg sqlitegen.InsertAuditParams) error {
		return sqlitegen.New(db).InsertAudit(ctx, arg)
	},
	InsertCredential: func(ctx context.Context, db queryConn, arg sqlitegen.InsertCredentialParams) error {
		return sqlitegen.New(db).InsertCredential(ctx, arg)
	},
	InsertNamespace: func(ctx context.Context, db queryConn, arg sqlitegen.InsertNamespaceParams) error {
		return sqlitegen.New(db).InsertNamespace(ctx, arg)
	},
	InsertPrincipal: func(ctx context.Context, db queryConn, arg sqlitegen.InsertPrincipalParams) error {
		return sqlitegen.New(db).InsertPrincipal(ctx, arg)
	},
	LastAuditSequence: func(ctx context.Context, db queryConn) (int64, error) {
		return sqlitegen.New(db).LastAuditSequence(ctx)
	},
	Namespace: func(ctx context.Context, db queryConn, arg sqlitegen.NamespaceParams) (string, error) {
		return sqlitegen.New(db).Namespace(ctx, arg)
	},
	NamespaceAssignments: func(ctx context.Context, db queryConn, arg sqlitegen.NamespaceAssignmentsParams) ([]access.Assignment, error) {
		return assignmentRows(sqlitegen.New(db).NamespaceAssignments(ctx, arg))
	},
	NamespacePrincipals: func(ctx context.Context, db queryConn, arg sqlitegen.NamespacePrincipalsParams) ([]access.PrincipalMetadata, error) {
		return principalRows(sqlitegen.New(db).NamespacePrincipals(ctx, arg))
	},
	Namespaces: func(ctx context.Context, db queryConn, arg sqlitegen.NamespacesParams) ([]string, error) {
		return sqlitegen.New(db).Namespaces(ctx, arg)
	},
	Principal: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalParams) (access.PrincipalMetadata, error) {
		return principalRecord(sqlitegen.New(db).Principal(ctx, arg))
	},
	PrincipalAssignments: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalAssignmentsParams) ([]access.Assignment, error) {
		return assignmentRows(sqlitegen.New(db).PrincipalAssignments(ctx, arg))
	},
	PrincipalCredentials: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalCredentialsParams) ([]access.CredentialMetadata, error) {
		return credentialRows(sqlitegen.New(db).PrincipalCredentials(ctx, arg))
	},
	Principals: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalsParams) ([]access.PrincipalMetadata, error) {
		return principalRows(sqlitegen.New(db).Principals(ctx, arg))
	},
	PushCredentialExpiry: func(ctx context.Context, db queryConn, arg sqlitegen.PushCredentialExpiryParams) (sql.NullInt64, error) {
		return sqlitegen.New(db).PushCredentialExpiry(ctx, arg)
	},
	RecordBootstrap: func(ctx context.Context, db queryConn, arg sqlitegen.RecordBootstrapParams) error {
		return sqlitegen.New(db).RecordBootstrap(ctx, arg)
	},
	RevokeCredential: func(ctx context.Context, db queryConn, arg sqlitegen.RevokeCredentialParams) error {
		return sqlitegen.New(db).RevokeCredential(ctx, arg)
	},
	SetAdmin: func(ctx context.Context, db queryConn, arg sqlitegen.SetAdminParams) error {
		return sqlitegen.New(db).SetAdmin(ctx, arg)
	},
	UpdateAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.UpdateAssignmentParams) error {
		return sqlitegen.New(db).UpdateAssignment(ctx, arg)
	},
	UsableAdmin: func(ctx context.Context, db queryConn) (string, error) {
		return sqlitegen.New(db).UsableAdmin(ctx)
	},
}
