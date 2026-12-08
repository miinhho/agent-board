// Package identity defines authenticated caller data shared by components.
package identity

// Only verified ingress credentials may establish a Principal.
type Principal struct {
	TenantID  string
	SubjectID string
	Kind      Kind
}

type Kind string

const (
	User     Kind = "user"
	Workload Kind = "workload"
)
