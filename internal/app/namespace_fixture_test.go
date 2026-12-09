package app

import (
	"slices"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type fixtureCredential struct {
	Token     string
	Principal identity.Actor
}

func testPrincipal(p identity.Principal) principalSettings {
	return principalSettings{Kind: p.Kind, SubjectID: p.SubjectID}
}

func fixtureAdmission(settings serviceSettings, credentials []fixtureCredential, operators ...identity.Actor) serviceSettings {
	for _, entry := range credentials {
		p := testPrincipal(entry.Principal.Principal)
		settings.Credentials = append(settings.Credentials, credentialSettings{Token: entry.Token, Principal: p})
		fixtureMember(&settings, entry.Principal)
	}
	for _, actor := range operators {
		fixtureMember(&settings, actor)
		policy := settings.Namespaces[actor.Namespace]
		policy.Operators = append(policy.Operators, testPrincipal(actor.Principal))
		settings.Namespaces[actor.Namespace] = policy
	}
	return settings
}

func fixtureMember(settings *serviceSettings, actor identity.Actor) {
	if settings.Namespaces == nil {
		settings.Namespaces = make(map[string]namespaceSettings)
	}
	p := testPrincipal(actor.Principal)
	policy := settings.Namespaces[actor.Namespace]
	if !slices.Contains(policy.Members, p) {
		policy.Members = append(policy.Members, p)
	}
	settings.Namespaces[actor.Namespace] = policy
}

func fixtureExecutionWorkload(settings *serviceSettings, owner identity.Actor, worker workload) {
	actor := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: worker.SubjectID}}
	fixtureMember(settings, actor)
	if settings.Execution.Workloads == nil {
		settings.Execution.Workloads = make(map[string]map[string]workload)
	}
	if settings.Execution.Workloads[owner.Namespace] == nil {
		settings.Execution.Workloads[owner.Namespace] = make(map[string]workload)
	}
	settings.Execution.Workloads[owner.Namespace][owner.SubjectID] = worker
}
