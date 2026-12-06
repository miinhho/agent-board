// Package identity defines authenticated caller data shared by components.
package identity

// Principal identifies the tenant and actor verified by an ingress adapter.
// Request payloads and unverified headers cannot establish a Principal.
type Principal struct {
	TenantID  string
	SubjectID string
	Kind      Kind
}

// Kind distinguishes an end user from a workload identity.
type Kind string

const (
	User     Kind = "user"
	Workload Kind = "workload"
)
