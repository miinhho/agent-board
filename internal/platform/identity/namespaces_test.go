package identity

import (
	"errors"
	"strings"
	"testing"
)

func TestNamespacesSeparateMembershipAndOperatorAuthority(t *testing.T) {
	alice := Principal{Kind: User, SubjectID: "alice"}
	bob := Principal{Kind: User, SubjectID: "bob"}
	worker := Principal{Kind: Workload, SubjectID: "alice"}
	policy, err := NewNamespaces(map[string]Membership{
		"red":  {Members: []Principal{alice, bob, worker}, Operators: []Principal{alice}},
		"blue": {Members: []Principal{alice}},
		"ops":  {Members: []Principal{worker}, Operators: []Principal{worker}},
	})
	if err != nil {
		t.Fatal(err)
	}
	red, err := policy.Admit("red", alice)
	if err != nil || !policy.IsOperator(red) {
		t.Fatalf("red operator admission: %v", err)
	}
	blue, err := policy.Admit("blue", alice)
	if err != nil || policy.IsOperator(blue) || blue.Principal != red.Principal || blue.Namespace == red.Namespace {
		t.Fatalf("blue must admit the same principal without operator authority: %+v (%v)", blue, err)
	}
	redWorker, err := policy.Admit("red", worker)
	if err != nil || policy.IsOperator(redWorker) {
		t.Fatalf("workload with the user's subject ID must not inherit authority: %+v (%v)", redWorker, err)
	}
	operator, err := policy.Admit("ops", worker)
	if err != nil || !policy.IsOperator(operator) {
		t.Fatalf("explicit workload operator admission: %+v (%v)", operator, err)
	}
	for _, attempt := range []struct {
		name      string
		principal Principal
		want      error
	}{
		{"blue", bob, ErrNamespaceDenied},
		{"blue", worker, ErrNamespaceDenied},
		{"unknown", alice, ErrNamespaceDenied},
		{"", alice, ErrInvalidNamespace},
		{" Blue", alice, ErrInvalidNamespace},
		{strings.Repeat("n", 64), alice, ErrInvalidNamespace},
	} {
		if _, err := policy.Admit(attempt.name, attempt.principal); !errors.Is(err, attempt.want) {
			t.Errorf("admit %q for %v: got %v, want %v", attempt.name, attempt.principal, err, attempt.want)
		}
	}
}

func TestNamespacesRejectAmbiguousOrUnadmittedOperatorConfiguration(t *testing.T) {
	user := Principal{Kind: User, SubjectID: "alice"}
	worker := Principal{Kind: Workload, SubjectID: "runner"}
	for _, entry := range []Membership{
		{Members: []Principal{user, user}},
		{Operators: []Principal{user}},
		{Members: []Principal{user}, Operators: []Principal{user, user}},
		{Members: []Principal{worker}, Operators: []Principal{user}},
	} {
		if _, err := NewNamespaces(map[string]Membership{"red": entry}); err == nil {
			t.Errorf("accepted invalid membership: %+v", entry)
		}
	}
}
