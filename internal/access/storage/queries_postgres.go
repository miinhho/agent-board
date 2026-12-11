package storage

import (
	"context"
	"database/sql"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/access/storage/internal/sqlitegen"
)

var postgresQueries = querySet{
	AssignmentRole: func(ctx context.Context, db queryConn, arg sqlitegen.AssignmentRoleParams) (string, error) {
		return postgresgen.New(db).AssignmentRole(ctx, postgresgen.AssignmentRoleParams(arg))
	},
	AssignmentsForCaller: func(ctx context.Context, db queryConn, arg sqlitegen.AssignmentsForCallerParams) ([]access.Assignment, error) {
		return assignmentRows(postgresgen.New(db).AssignmentsForCaller(ctx, postgresgen.AssignmentsForCallerParams(arg)))
	},
	AuditEvent: func(ctx context.Context, db queryConn, arg sqlitegen.AuditEventParams) (access.AuditEvent, error) {
		return auditRecord(postgresgen.New(db).AuditEvent(ctx, postgresgen.AuditEventParams(arg)))
	},
	AuditEvents: func(ctx context.Context, db queryConn, arg sqlitegen.AuditEventsParams) ([]access.AuditEvent, error) {
		return auditRows(postgresgen.New(db).AuditEvents(ctx, postgresgen.AuditEventsParams{AfterSequence: arg.AfterSequence, PageLimit: int32(arg.PageLimit)}))
	},
	AuthorityID: func(ctx context.Context, db queryConn) (string, error) {
		return postgresgen.New(db).AuthorityID(ctx)
	},
	BootstrapRequest: func(ctx context.Context, db queryConn) (string, error) {
		return postgresgen.New(db).BootstrapRequest(ctx)
	},
	BootstrapVerifier: func(ctx context.Context, db queryConn, arg sqlitegen.BootstrapVerifierParams) ([]byte, error) {
		return postgresgen.New(db).BootstrapVerifier(ctx, postgresgen.BootstrapVerifierParams(arg))
	},
	Credential: func(ctx context.Context, db queryConn, arg sqlitegen.CredentialParams) (access.CredentialMetadata, error) {
		return credentialRecord(postgresgen.New(db).Credential(ctx, postgresgen.CredentialParams(arg)))
	},
	CredentialCaller: func(ctx context.Context, db queryConn, arg sqlitegen.CredentialCallerParams) (callerResult, error) {
		return callerRecord(postgresgen.New(db).CredentialCaller(ctx, postgresgen.CredentialCallerParams(arg)))
	},
	DeleteAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.DeleteAssignmentParams) error {
		return postgresgen.New(db).DeleteAssignment(ctx, postgresgen.DeleteAssignmentParams(arg))
	},
	DisablePrincipal: func(ctx context.Context, db queryConn, arg sqlitegen.DisablePrincipalParams) error {
		return postgresgen.New(db).DisablePrincipal(ctx, postgresgen.DisablePrincipalParams(arg))
	},
	EnabledAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.EnabledAssignmentParams) (string, error) {
		return postgresgen.New(db).EnabledAssignment(ctx, postgresgen.EnabledAssignmentParams(arg))
	},
	EnabledWorkloads: func(ctx context.Context, db queryConn, arg sqlitegen.EnabledWorkloadsParams) ([]string, error) {
		return postgresgen.New(db).EnabledWorkloads(ctx, postgresgen.EnabledWorkloadsParams{Namespace: arg.Namespace, AfterID: arg.AfterID, PageLimit: int32(arg.PageLimit)})
	},
	FirstAuditIsOnlyBootstrap: func(ctx context.Context, db queryConn, arg sqlitegen.FirstAuditIsOnlyBootstrapParams) (access.AuditEvent, error) {
		return auditRecord(postgresgen.New(db).FirstAuditIsOnlyBootstrap(ctx, postgresgen.FirstAuditIsOnlyBootstrapParams(arg)))
	},
	HasAuthorityRecords: func(ctx context.Context, db queryConn) (bool, error) {
		present, err := postgresgen.New(db).HasAuthorityRecords(ctx)
		return present != 0, err
	},
	InsertAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.InsertAssignmentParams) error {
		return postgresgen.New(db).InsertAssignment(ctx, postgresgen.InsertAssignmentParams(arg))
	},
	InsertAudit: func(ctx context.Context, db queryConn, arg sqlitegen.InsertAuditParams) error {
		return postgresgen.New(db).InsertAudit(ctx, postgresgen.InsertAuditParams(arg))
	},
	InsertCredential: func(ctx context.Context, db queryConn, arg sqlitegen.InsertCredentialParams) error {
		return postgresgen.New(db).InsertCredential(ctx, postgresgen.InsertCredentialParams(arg))
	},
	InsertNamespace: func(ctx context.Context, db queryConn, arg sqlitegen.InsertNamespaceParams) error {
		return postgresgen.New(db).InsertNamespace(ctx, postgresgen.InsertNamespaceParams(arg))
	},
	InsertPrincipal: func(ctx context.Context, db queryConn, arg sqlitegen.InsertPrincipalParams) error {
		return postgresgen.New(db).InsertPrincipal(ctx, postgresgen.InsertPrincipalParams(arg))
	},
	LastAuditSequence: func(ctx context.Context, db queryConn) (int64, error) {
		return postgresgen.New(db).LastAuditSequence(ctx)
	},
	Namespace: func(ctx context.Context, db queryConn, arg sqlitegen.NamespaceParams) (string, error) {
		return postgresgen.New(db).Namespace(ctx, postgresgen.NamespaceParams(arg))
	},
	NamespaceAssignments: func(ctx context.Context, db queryConn, arg sqlitegen.NamespaceAssignmentsParams) ([]access.Assignment, error) {
		return assignmentRows(postgresgen.New(db).NamespaceAssignments(ctx, postgresgen.NamespaceAssignmentsParams{Namespace: arg.Namespace, AfterKind: arg.AfterKind, AfterID: arg.AfterID, PageLimit: int32(arg.PageLimit)}))
	},
	NamespacePrincipals: func(ctx context.Context, db queryConn, arg sqlitegen.NamespacePrincipalsParams) ([]access.PrincipalMetadata, error) {
		return principalRows(postgresgen.New(db).NamespacePrincipals(ctx, postgresgen.NamespacePrincipalsParams{Namespace: arg.Namespace, AfterKind: arg.AfterKind, AfterID: arg.AfterID, PageLimit: int32(arg.PageLimit)}))
	},
	Namespaces: func(ctx context.Context, db queryConn, arg sqlitegen.NamespacesParams) ([]string, error) {
		return postgresgen.New(db).Namespaces(ctx, postgresgen.NamespacesParams{AfterName: arg.AfterName, PageLimit: int32(arg.PageLimit)})
	},
	Principal: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalParams) (access.PrincipalMetadata, error) {
		return principalRecord(postgresgen.New(db).Principal(ctx, postgresgen.PrincipalParams(arg)))
	},
	PrincipalAssignments: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalAssignmentsParams) ([]access.Assignment, error) {
		return assignmentRows(postgresgen.New(db).PrincipalAssignments(ctx, postgresgen.PrincipalAssignmentsParams{Kind: arg.Kind, SubjectID: arg.SubjectID, AfterName: arg.AfterName, PageLimit: int32(arg.PageLimit)}))
	},
	PrincipalCredentials: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalCredentialsParams) ([]access.CredentialMetadata, error) {
		return credentialRows(postgresgen.New(db).PrincipalCredentials(ctx, postgresgen.PrincipalCredentialsParams{Kind: arg.Kind, SubjectID: arg.SubjectID, AfterID: arg.AfterID, PageLimit: int32(arg.PageLimit)}))
	},
	Principals: func(ctx context.Context, db queryConn, arg sqlitegen.PrincipalsParams) ([]access.PrincipalMetadata, error) {
		return principalRows(postgresgen.New(db).Principals(ctx, postgresgen.PrincipalsParams{AfterKind: arg.AfterKind, AfterID: arg.AfterID, PageLimit: int32(arg.PageLimit)}))
	},
	PushCredentialExpiry: func(ctx context.Context, db queryConn, arg sqlitegen.PushCredentialExpiryParams) (sql.NullInt64, error) {
		return postgresgen.New(db).PushCredentialExpiry(ctx, postgresgen.PushCredentialExpiryParams(arg))
	},
	RecordBootstrap: func(ctx context.Context, db queryConn, arg sqlitegen.RecordBootstrapParams) error {
		return postgresgen.New(db).RecordBootstrap(ctx, postgresgen.RecordBootstrapParams(arg))
	},
	RevokeCredential: func(ctx context.Context, db queryConn, arg sqlitegen.RevokeCredentialParams) error {
		return postgresgen.New(db).RevokeCredential(ctx, postgresgen.RevokeCredentialParams(arg))
	},
	SetAdmin: func(ctx context.Context, db queryConn, arg sqlitegen.SetAdminParams) error {
		return postgresgen.New(db).SetAdmin(ctx, postgresgen.SetAdminParams(arg))
	},
	UpdateAssignment: func(ctx context.Context, db queryConn, arg sqlitegen.UpdateAssignmentParams) error {
		return postgresgen.New(db).UpdateAssignment(ctx, postgresgen.UpdateAssignmentParams(arg))
	},
	UsableAdmin: func(ctx context.Context, db queryConn) (string, error) {
		return postgresgen.New(db).UsableAdmin(ctx)
	},
	InsertAuthority: func(ctx context.Context, db queryConn, id string) error {
		return postgresgen.New(db).InsertAuthority(ctx, postgresgen.InsertAuthorityParams{ID: id})
	},
	LockAuthority: func(ctx context.Context, db queryConn) (string, error) {
		return postgresgen.New(db).LockAuthority(ctx)
	},
}
