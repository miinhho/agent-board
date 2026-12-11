package identity

// Principal identifies the verified caller independently of the resource scope.
type Principal struct {
	SubjectID string
	Kind      Kind
}

func (p Principal) Valid() bool {
	return p.SubjectID != "" && (p.Kind == User || p.Kind == Workload)
}

// Actor pairs a principal with the namespace authorized for this operation.
type Actor struct {
	Namespace string
	Principal
}

func (a Actor) Valid() bool {
	return a.Principal.Valid() && ValidNamespace(a.Namespace)
}

type Kind string

const (
	User     Kind = "user"
	Workload Kind = "workload"
)
