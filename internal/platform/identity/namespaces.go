package identity

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
)

var (
	ErrInvalidNamespace = errors.New("invalid namespace")
	ErrNamespaceDenied  = errors.New("namespace access denied")
	namespaceName       = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
)

type Membership struct {
	Members   []Principal
	Operators []Principal
}

// Namespaces is an immutable admission policy shared by a process's roles.
// Namespace admission does not replace operation or resource authorization.
type Namespaces struct {
	members   map[string]map[Principal]struct{}
	operators map[string]map[Principal]struct{}
}

func NewNamespaces(entries map[string]Membership) (Namespaces, error) {
	policy := Namespaces{
		members:   make(map[string]map[Principal]struct{}, len(entries)),
		operators: make(map[string]map[Principal]struct{}),
	}
	for name, entry := range entries {
		if !ValidNamespace(name) {
			return Namespaces{}, ErrInvalidNamespace
		}
		members := make(map[Principal]struct{}, len(entry.Members))
		for _, p := range entry.Members {
			if !p.Valid() {
				return Namespaces{}, fmt.Errorf("namespace %q: invalid member", name)
			}
			if _, ok := members[p]; ok {
				return Namespaces{}, fmt.Errorf("namespace %q: duplicate member", name)
			}
			members[p] = struct{}{}
		}
		policy.members[name] = members
		if len(entry.Operators) == 0 {
			continue
		}
		operators := make(map[Principal]struct{}, len(entry.Operators))
		for _, p := range entry.Operators {
			if _, ok := members[p]; !ok {
				return Namespaces{}, fmt.Errorf("namespace %q: operator must be an admitted principal", name)
			}
			if _, ok := operators[p]; ok {
				return Namespaces{}, fmt.Errorf("namespace %q: duplicate operator", name)
			}
			operators[p] = struct{}{}
		}
		policy.operators[name] = operators
	}
	return policy, nil
}

func ValidNamespace(name string) bool {
	return len(name) <= 63 && namespaceName.MatchString(name)
}

func (p Namespaces) Admit(name string, principal Principal) (Actor, error) {
	if !ValidNamespace(name) {
		return Actor{}, ErrInvalidNamespace
	}
	if _, ok := p.members[name][principal]; !ok {
		return Actor{}, ErrNamespaceDenied
	}
	return Actor{Namespace: name, Principal: principal}, nil
}

// AdmitWorkload requires both the user and the configured workload to be admitted
// in the same namespace. It does not authorize any particular operation.
func (p Namespaces) AdmitWorkload(owner Actor, subjectID string) (Actor, error) {
	if owner.Kind != User {
		return Actor{}, ErrNamespaceDenied
	}
	if _, err := p.Admit(owner.Namespace, owner.Principal); err != nil {
		return Actor{}, err
	}
	if subjectID == "" {
		return Actor{}, errors.New("no workload configured for operation")
	}
	return p.Admit(owner.Namespace, Principal{Kind: Workload, SubjectID: subjectID})
}

// AdmittedNames lists only the namespaces that admit the specified principal.
func (p Namespaces) AdmittedNames(principal Principal) []string {
	var names []string
	for name, members := range p.members {
		if _, ok := members[principal]; ok {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func (p Namespaces) IsOperator(actor Actor) bool {
	_, ok := p.operators[actor.Namespace][actor.Principal]
	return ok
}
