package app

import (
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
)

func registerAccessCaller(server grpc.ServiceRegistrar, policy identity.Namespaces, admission *gatewayAdmission) {
	if admission != nil {
		grpctransport.RegisterLiveAccessCaller(server, admission.authority, admission.caller)
		return
	}
	grpctransport.RegisterConfiguredAccessCaller(server, policy)
}
