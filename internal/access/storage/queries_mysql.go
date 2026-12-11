package storage

import (
	"context"
	"database/sql"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/access/storage/internal/sqlitegen"
)

var mysqlQueries = querySet{
	AssignmentRole: func(ctx context.Context, db queryConn, arg sqlitegen.AssignmentRoleParams) (string, error) {
		return mysqlgen.New(db).AssignmentRole(ctx, mysqlgen.AssignmentRoleParams(arg))
	},
	AssignmentsForCaller: func(ctx context.Context, db queryConn, arg sqlitegen.AssignmentsForCallerParams) ([]access.Assignment, error) {
		return assignmentRows(mysqlgen.New(db).AssignmentsForCaller(ctx, mysqlgen.AssignmentsForCallerParams(arg)))
	},
	AuditEvent: func(ctx context.Context, db queryConn, arg sqlitegen.AuditEventParams) (access.AuditEvent, error) {
		return auditRecord(mysqlgen.New(db).AuditEvent(ctx, mysqlgen.AuditEventParams(arg)))
	},
	AuditEvents: func(ctx context.Context, db queryConn, arg sqlitegen.AuditEventsParams) ([]access.AuditEvent, error) {
		return auditRows(mysqlgen.New(db).AuditEvents(ctx, mysqlgen.AuditEventsParams{AfterSequence: arg.AfterSequence, Limit: int32(arg.PageLimit)}))
	},
	AuthorityID: func(ctx context.Context, db queryConn) (string, error) {
		return mysqlgen.New(db).AuthorityID(ctx)
	},
	BootstrapRequest: func(ctx context.Context, db queryConn) (string, error) {
		return mysqlgen.New(db).BootstrapRequest(ctx)
	},
	BootstrapVerifier: func(ctx context.Context, db queryConn, arg sqlitegen.BootstrapVerifierParams) ([]byte, error) {
		return mysqlgen.New(db).BootstrapVerifier(ctx, mysqlgen.BootstrapVerifierParams(arg))
	},
	Credential: func(ctx context.Context, db queryConn, arg sqlitegen.CredentialParams) (access.CredentialMetadata, error) {
		return credentialRecord(mysqlgen.New(db).Credential(ctx, mysqlgen.CredentialParams(arg)))
	},
	CredentialCaller: func(ctx context.Context, db queryConn, arg sqlitegen.CredentialCallerParams) (callerResult, error) {
		return callerRecord(mysqlgen.New(db).CredentialCaller(ctx, mysqlgen.CredentialCallerParams(arg)))
	},
	DeleteAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.DeleteAssignmentParams) error {
		return mysqlgen.New(db).DeleteAssignment(ctx, mysqlgen.DeleteAssignmentParams(arg))
	},
	DisablePrincipal: func(ctx context.Context, db queryConn, arg sqlitegen.DisablePrincipalParams) error {
		return mysqlgen.New(db).DisablePrincipal(ctx, mysqlgen.DisablePrincipalParams(arg))
	},
	EnabledAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.EnabledAssignmentParams) (string, error) {
		return mysqlgen.New(db).EnabledAssignment(ctx, mysqlgen.EnabledAssignmentParams(arg))
	},
	EnabledWorkloads: func(ctx context.Context, db queryConn, arg sqlitegen.EnabledWorkloadsParams) ([]string, error) {
		return mysqlgen.New(db).EnabledWorkloads(ctx, mysqlgen.EnabledWorkloadsParams{Namespace: arg.Namespace, AfterID: arg.AfterID, Limit: int32(arg.PageLimit)})
	},
	FirstAuditIsOnlyBootstrap: func(ctx context.Context, db queryConn, arg sqlitegen.FirstAuditIsOnlyBootstrapParams) (access.AuditEvent, error) {
		return auditRecord(mysqlgen.New(db).FirstAuditIsOnlyBootstrap(ctx, mysqlgen.FirstAuditIsOnlyBootstrapParams(arg)))
	},
	HasAuthorityRecords: func(ctx context.Context, db queryConn) (bool, error) {
		present, err := mysqlgen.New(db).HasAuthorityRecords(ctx)
		return present != 0, err
	},
	InsertAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.InsertAssignmentParams) error {
		return mysqlgen.New(db).InsertAssignment(ctx, mysqlgen.InsertAssignmentParams(arg))
	},
	InsertAudit: func(ctx context.Context, db queryConn, arg sqlitegen.InsertAuditParams) error {
		return mysqlgen.New(db).InsertAudit(ctx, mysqlgen.InsertAuditParams(arg))
	},
	InsertCredential: func(ctx context.Context, db queryConn, arg sqlitegen.InsertCredentialParams) error {
		return mysqlgen.New(db).InsertCredential(ctx, mysqlgen.InsertCredentialParams(arg))
	},
	InsertNamespace: func(ctx context.Context, db queryConn, arg sqlitegen.InsertNamespaceParams) error {
		return mysqlgen.New(db).InsertNamespace(ctx, mysqlgen.InsertNamespaceParams(arg))
	},
	InsertPrincipal: func(ctx context.Context, db queryConn, arg sqlitegen.InsertPrincipalParams) error {
		return mysqlgen.New(db).InsertPrincipal(ctx, mysqlgen.InsertPrincipalParams(arg))
	},
	LastAuditSequence: func(ctx context.Context, db queryConn) (int64, error) {
		return mysqlgen.New(db).LastAuditSequence(ctx)
	},
	Namespace: func(ctx context.Context, db queryConn, arg sqlitegen.NamespaceParams) (string, error) {
		return mysqlgen.New(db).Namespace(ctx, mysqlgen.NamespaceParams(arg))
	},
	NamespaceAssignments: func(ctx context.Context, db queryConn, arg sqlitegen.NamespaceAssignmentsParams) ([]access.Assignment, error) {
		return assignmentRows(mysqlgen.New(db).NamespaceAssignments(ctx, mysqlgen.NamespaceAssignmentsParams{Namespace: arg.Namespace, AfterKind: arg.AfterKind, AfterID: arg.AfterID, Limit: int32(arg.PageLimit)}))
	},
	NamespacePrincipals: func(ctx context.Context, db queryConn, arg sqlitegen.NamespacePrincipalsParams) ([]access.PrincipalMetadata, error) {
		return principalRows(mysqlgen.New(db).NamespacePrincipals(ctx, mysqlgen.NamespacePrincipalsParams{Namespace: arg.Namespace, AfterKind: arg.AfterKind, AfterID: arg.AfterID, Limit: int32(arg.PageLimit)}))
	},
	Namespaces: func(ctx context.Context, db queryConn, arg sqlitegen.NamespacesParams) ([]string, error) {
		return mysqlgen.New(db).Namespaces(ctx, mysqlgen.NamespacesParams{AfterName: arg.AfterName, Limit: int32(arg.PageLimit)})
	},
	Principal: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalParams) (access.PrincipalMetadata, error) {
		return principalRecord(mysqlgen.New(db).Principal(ctx, mysqlgen.PrincipalParams(arg)))
	},
	PrincipalAssignments: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalAssignmentsParams) ([]access.Assignment, error) {
		return assignmentRows(mysqlgen.New(db).PrincipalAssignments(ctx, mysqlgen.PrincipalAssignmentsParams{Kind: arg.Kind, SubjectID: arg.SubjectID, AfterName: arg.AfterName, Limit: int32(arg.PageLimit)}))
	},
	PrincipalCredentials: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalCredentialsParams) ([]access.CredentialMetadata, error) {
		return credentialRows(mysqlgen.New(db).PrincipalCredentials(ctx, mysqlgen.PrincipalCredentialsParams{Kind: arg.Kind, SubjectID: arg.SubjectID, AfterID: arg.AfterID, Limit: int32(arg.PageLimit)}))
	},
	Principals: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalsParams) ([]access.PrincipalMetadata, error) {
		return principalRows(mysqlgen.New(db).Principals(ctx, mysqlgen.PrincipalsParams{AfterKind: arg.AfterKind, AfterID: arg.AfterID, Limit: int32(arg.PageLimit)}))
	},
	PushCredentialExpiry: func(ctx context.Context, db queryConn, arg sqlitegen.PushCredentialExpiryParams) (sql.NullInt64, error) {
		return mysqlgen.New(db).PushCredentialExpiry(ctx, mysqlgen.PushCredentialExpiryParams(arg))
	},
	RecordBootstrap: func(ctx context.Context, db queryConn, arg sqlitegen.RecordBootstrapParams) error {
		return mysqlgen.New(db).RecordBootstrap(ctx, mysqlgen.RecordBootstrapParams(arg))
	},
	RevokeCredential: func(ctx context.Context, db queryConn, arg sqlitegen.RevokeCredentialParams) error {
		return mysqlgen.New(db).RevokeCredential(ctx, mysqlgen.RevokeCredentialParams(arg))
	},
	SetAdmin: func(ctx context.Context, db queryConn, arg sqlitegen.SetAdminParams) error {
		return mysqlgen.New(db).SetAdmin(ctx, mysqlgen.SetAdminParams(arg))
	},
	UpdateAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.UpdateAssignmentParams) error {
		return mysqlgen.New(db).UpdateAssignment(ctx, mysqlgen.UpdateAssignmentParams(arg))
	},
	UsableAdmin: func(ctx context.Context, db queryConn) (string, error) {
		return mysqlgen.New(db).UsableAdmin(ctx)
	},
	InsertAuthority: func(ctx context.Context, db queryConn, id string) error {
		return mysqlgen.New(db).InsertAuthority(ctx, mysqlgen.InsertAuthorityParams{ID: id})
	},
	LockAuthority: func(ctx context.Context, db queryConn) (string, error) {
		return mysqlgen.New(db).LockAuthority(ctx)
	},
}
