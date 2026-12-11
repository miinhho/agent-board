package bench_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/inbox"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

var owner = identity.Actor{Namespace: "bench", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}

func BenchmarkExecutionListRunIDs(b *testing.B) {
	const pageSize = 32
	for _, size := range []int{128, 1024} {
		b.Run(fmt.Sprintf("runs=%d", size), func(b *testing.B) {
			ctx := b.Context()
			store, err := executionstorage.OpenSQLiteStore(ctx, filepath.Join(b.TempDir(), "execution.sqlite"))
			requireOK(b, err)
			b.Cleanup(func() {
				if err := store.Close(); err != nil {
					b.Error(err)
				}
			})
			spec := execution.TaskSpec{
				WorkspaceID: "workspace", Argv: []string{"program"},
				Schedule:   execution.Schedule{Kind: execution.ScheduleManual},
				RunTimeout: time.Hour, AttemptTimeout: time.Minute, MaxFailures: 1,
			}
			var origin execution.RunOrigin
			task, err := store.CreateTask(ctx, owner, "task", spec, origin)
			requireOK(b, err)
			ids := make([]string, size)
			input := make([]byte, 1024)
			for i := range ids {
				run, err := store.StartRun(ctx, owner, task.ID, strconv.Itoa(i), input, origin)
				requireOK(b, err)
				ids[i] = run.ID
			}
			for _, page := range []struct {
				name, cursor string
				start        int
			}{{name: "first"}, {name: "late", cursor: ids[size-2*pageSize-1], start: size - 2*pageSize}} {
				b.Run(page.name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						got, next, err := store.ListRunIDs(b.Context(), owner, task.ID, page.cursor, pageSize)
						if err != nil || len(got) != pageSize || got[0] != ids[page.start] || next != ids[page.start+pageSize-1] {
							b.Fatalf("invalid page: %d IDs, cursor %q, error %v", len(got), next, err)
						}
					}
				})
			}
		})
	}
}

func BenchmarkInboxPublishClaimAck(b *testing.B) {
	const topic, subscription = "signals", "worker"
	consumer := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	ctx := b.Context()
	path := filepath.Join(b.TempDir(), "inbox.sqlite")
	var store *inboxstorage.SQLiteStore
	b.Cleanup(func() {
		if store != nil {
			if err := store.Close(); err != nil {
				b.Error(err)
			}
		}
	})
	open := func() *inbox.Service {
		var err error
		store, err = inboxstorage.OpenSQLite(ctx, path)
		requireOK(b, err)
		service, err := inbox.NewService(store, time.Minute, identity.Namespaces{})
		requireOK(b, err)
		requireOK(b, service.Subscribe(ctx, consumer, inbox.SubscribeRequest{Topic: topic, SubscriptionID: subscription}))
		return service
	}
	var ids [128]string
	for i := range ids {
		ids[i] = strconv.Itoa(i)
	}
	payload := make([]byte, 256)
	service := open()
	i := 0
	b.ReportAllocs()
	for b.Loop() {
		if i == len(ids) {
			// Keep retained messages bounded independently of the benchtime.
			b.StopTimer()
			err := store.Close()
			store = nil
			requireOK(b, err)
			requireOK(b, os.Remove(path))
			service, i = open(), 0
			b.StartTimer()
		}
		id := ids[i]
		requireOK(b, service.Publish(ctx, owner, inbox.PublishRequest{Topic: topic, MessageID: id, Payload: payload}))
		delivery, ok, err := service.Claim(ctx, consumer, subscription)
		if err != nil || !ok || delivery.MessageID != id {
			b.Fatalf("claim %q: got %q, found %t, error %v", id, delivery.MessageID, ok, err)
		}
		requireOK(b, service.Ack(ctx, consumer, delivery.Lease))
		i++
	}
}

func requireOK(b *testing.B, err error) {
	b.Helper()
	if err != nil {
		b.Fatal(err)
	}
}
