package grpctransport_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/registeredruntimev1"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type registeredRuntimeAdmissionFunc func(context.Context, string, access.RegisteredRuntimeAdmission) error

func (f registeredRuntimeAdmissionFunc) AdmitRegisteredRuntime(ctx context.Context, bearer string, request access.RegisteredRuntimeAdmission) error {
	return f(ctx, bearer, request)
}

func TestRegisteredRuntimePrivateWire(t *testing.T) {
	const authority, worker, bearer = "authority", "gateway", "dedicated-gateway-workload-secret"
	pin := command.RegisteredPin{Namespace: "red", CapabilityID: "cap", CapabilityRevision: "v1", CommandID: "command", CommandRevision: "v2", Mode: command.RegisteredHandlerMode, Digest: strings.Repeat("a", 64)}
	otherPin := pin
	otherPin.Digest = strings.Repeat("b", 64)
	actor := identity.Actor{Namespace: pin.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}
	grant, err := auth.NewRegisteredRuntimeGrant(authority, bytes.Repeat([]byte{7}, 32))
	check(t, err)
	started, stopped := make(chan struct{}), make(chan struct{})
	var admissionCalls, starts atomic.Int32
	runtime := workspace.RegisteredRuntime{
		Permits: func(got identity.Actor) bool { return got == actor },
		Invoke: func(ctx context.Context, _ identity.Actor, input json.RawMessage) (json.RawMessage, error) {
			starts.Add(1)
			switch string(input) {
			case `{"wait":true}`:
				close(started)
				<-ctx.Done()
				close(stopped)
				return nil, ctx.Err()
			case `{"deadline":true}`:
				return nil, context.DeadlineExceeded
			case `{"overflow":true}`:
				return nil, command.ErrCommandOutputOverflow
			case `{"invalid":true}`:
				return nil, command.ErrInvalidCommandInput
			default:
				return json.RawMessage(`{"started":true}`), nil
			}
		},
	}
	commands, err := workspace.NewRegisteredCommands(map[command.RegisteredPin]workspace.RegisteredRuntime{pin: runtime, otherPin: runtime}, 1, 1, 10*time.Second)
	check(t, err)
	source := registeredRuntimeAdmissionFunc(func(_ context.Context, token string, request access.RegisteredRuntimeAdmission) error {
		admissionCalls.Add(1)
		if token != bearer || request.AuthorityID != authority || request.Namespace != pin.Namespace || request.OwnerID != actor.SubjectID || request.WorkloadID != worker {
			return access.ErrPermissionDenied
		}
		switch request.CredentialID {
		case "origin":
			return nil
		case "revoked":
			return access.ErrPermissionDenied
		default:
			return errors.New("authority down")
		}
	})
	server := grpc.NewServer(grpc.WaitForHandlers(true), grpc.MaxRecvMsgSize(grpctransport.RegisteredRuntimeMaxRequestBytes), grpc.MaxSendMsgSize(grpctransport.RegisteredRuntimeMaxResponseBytes))
	check(t, grpctransport.RegisterRegisteredRuntimeServer(server, commands, source, grant, authority, worker))
	conn, _ := connectWireServer(t, server, insecure.NewCredentials())
	client, err := grpctransport.NewRegisteredRuntimeClient(conn, grant, worker, func(context.Context) (string, error) { return bearer, nil })
	check(t, err)
	ctx := metadata.NewOutgoingContext(wireTestContext(t), metadata.Pairs("authorization", "Bearer user-secret"))
	got, err := client.Invoke(ctx, actor, "origin", pin, json.RawMessage(`{}`))
	if err != nil || string(got) != `{"started":true}` {
		t.Fatalf("invoke = %s, %v", got, err)
	}

	token, err := grant.Issue(actor, worker, "origin", auth.RegisteredTarget(pin), time.Now())
	check(t, err)
	_, err = registeredruntimev1.NewRegisteredRuntimeClient(conn).Invoke(metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+bearer)), &registeredruntimev1.InvokeRequest{
		Grant: token, ArgumentsJson: []byte(`{}`),
		Pin: &registeredruntimev1.RegisteredPin{Namespace: otherPin.Namespace, CapabilityId: otherPin.CapabilityID, CapabilityRevision: otherPin.CapabilityRevision, CommandId: otherPin.CommandID, CommandRevision: otherPin.CommandRevision, Mode: otherPin.Mode, Digest: otherPin.Digest},
	})
	if status.Code(err) != codes.PermissionDenied || starts.Load() != 1 || admissionCalls.Load() != 1 {
		t.Fatalf("mismatched installed pin: %v; starts %d, admissions %d", err, starts.Load(), admissionCalls.Load())
	}
	for _, tc := range []struct {
		name, credential, input string
		want                    error
	}{
		{"revoked", "revoked", `{}`, command.ErrRegisteredDenied},
		{"authority outage", "outage", `{}`, command.ErrRegisteredUnavailable},
		{"invalid input", "origin", `{"invalid":true}`, command.ErrInvalidCommandInput},
		{"output overflow", "origin", `{"overflow":true}`, command.ErrCommandOutputOverflow},
		{"deadline", "origin", `{"deadline":true}`, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := client.Invoke(ctx, actor, tc.credential, pin, json.RawMessage(tc.input)); !errors.Is(err, tc.want) {
				t.Fatalf("invoke = %v, want %v", err, tc.want)
			}
		})
	}
	if starts.Load() != 4 {
		t.Fatalf("revoked or unavailable invocation reached runtime: %d starts", starts.Load())
	}

	call, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.Invoke(call, actor, "origin", pin, json.RawMessage(`{"wait":true}`))
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("runtime did not start")
	}
	before := admissionCalls.Load()
	if _, err := client.Invoke(ctx, actor, "origin", pin, json.RawMessage(`{}`)); !errors.Is(err, command.ErrRegisteredOverload) || admissionCalls.Load() != before {
		t.Fatalf("saturated call = %v, admission count %d (before %d)", err, admissionCalls.Load(), before)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled call = %v", err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("cancel did not reach runtime")
	}
}
