package inbox

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"pgregory.net/rapid"
)

const oracleLeaseTicks = 3

var oracleEpoch = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// The model keeps a publication log, not per-subscriber deliveries. A subscriber
// can read matching entries after its registration position. Actual delivery IDs
// and tokens are opaque observations, not inputs to the model's decisions.
type inboxOracle struct {
	tick         int
	publications []oraclePublication
	subscribers  map[string]oracleSubscription
	receipts     []oracleReceipt
	lastClaim    map[oracleSlot]int
	settled      map[oracleSlot]bool
}

type oraclePublication struct {
	id      string
	topic   string
	payload string
}

type oracleSubscription struct {
	topic string
	start int
}

type oracleSlot struct {
	subscriber string
	entry      int
}

type oracleReceipt struct {
	slot oracleSlot
	tick int
	seen Lease
}

func TestInboxRapidOracle(t *testing.T) {
	root := t.TempDir()
	rapid.Check(t, func(t *rapid.T) {
		path, err := os.MkdirTemp(root, "history-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(path); err != nil {
				t.Error(err)
			}
		})
		store, err := OpenSQLite(t.Context(), filepath.Join(path, "events.sqlite"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		m := &inboxOracle{
			subscribers: make(map[string]oracleSubscription),
			lastClaim:   make(map[oracleSlot]int),
			settled:     make(map[oracleSlot]bool),
		}
		store.now = func() time.Time { return oracleEpoch.Add(time.Duration(m.tick) * time.Nanosecond) }
		s, err := NewService(store, oracleLeaseTicks*time.Nanosecond)
		if err != nil {
			t.Fatal(err)
		}
		actor := identity.Principal{TenantID: "tenant", SubjectID: "worker", Kind: identity.Workload}
		m.subscribe(t, s, actor, "primary", "first")
		m.publish(t, s, actor, oraclePublication{id: "A", topic: "first", payload: ""})

		topic := rapid.SampledFrom([]string{"first", "second"})
		subscriber := rapid.SampledFrom([]string{"primary", "backup"})
		id := rapid.SampledFrom([]string{"A", "B", "C", "D", "E"})
		payload := rapid.SampledFrom([]string{"", "one", "two"})
		for range rapid.IntRange(10, 40).Draw(t, "steps") {
			switch rapid.SampledFrom([]string{"subscribe", "publish", "claim", "advance", "ack", "reject"}).Draw(t, "action") {
			case "subscribe":
				m.subscribe(t, s, actor, subscriber.Draw(t, "subscriber"), topic.Draw(t, "topic"))
			case "publish":
				m.publish(t, s, actor, oraclePublication{id.Draw(t, "id"), topic.Draw(t, "topic"), payload.Draw(t, "payload")})
			case "claim":
				m.claim(t, s, actor, subscriber.Draw(t, "subscriber"))
			case "advance":
				m.tick += rapid.IntRange(1, 4).Draw(t, "ticks")
			case "ack":
				m.settle(t, s, actor, false)
			case "reject":
				m.settle(t, s, actor, true)
			}
		}
	})
}

func (m *inboxOracle) subscribe(t *rapid.T, s *Service, actor identity.Principal, subscriber, topic string) {
	var want error
	if existing, ok := m.subscribers[subscriber]; !ok {
		m.subscribers[subscriber] = oracleSubscription{topic, len(m.publications)}
	} else if existing.topic != topic {
		want = ErrConflict
	}
	if err := s.Subscribe(t.Context(), actor, SubscribeRequest{Topic: topic, SubscriptionID: subscriber}); !errors.Is(err, want) {
		t.Fatalf("subscribe %q to %q: got %v, want %v", subscriber, topic, err, want)
	}
}

func (m *inboxOracle) publish(t *rapid.T, s *Service, actor identity.Principal, pub oraclePublication) {
	var want error
	found := false
	for _, entry := range m.publications {
		if entry.id != pub.id {
			continue
		}
		found = true
		if entry != pub {
			want = ErrConflict
		}
		break
	}
	if !found {
		m.publications = append(m.publications, pub)
	}
	if err := s.Publish(t.Context(), actor, PublishRequest{Topic: pub.topic, MessageID: pub.id, Payload: []byte(pub.payload)}); !errors.Is(err, want) {
		t.Fatalf("publish %+v: got %v, want %v", pub, err, want)
	}
}

func (m *inboxOracle) claim(t *rapid.T, s *Service, actor identity.Principal, subscriber string) {
	sub, exists := m.subscribers[subscriber]
	d, ok, err := s.Claim(t.Context(), actor, subscriber)
	if !exists {
		if !errors.Is(err, ErrNotFound) || ok {
			t.Fatalf("claim absent subscription %q: got %+v, %v, %v", subscriber, d, ok, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("claim %q: %v", subscriber, err)
	}

	for offset, pub := range m.publications[sub.start:] {
		slot := oracleSlot{subscriber, sub.start + offset}
		if pub.topic != sub.topic || m.settled[slot] {
			continue
		}
		if last, alreadyClaimed := m.lastClaim[slot]; alreadyClaimed && m.leaseActive(last) {
			continue
		}
		wantExpiry := oracleEpoch.Add(time.Duration(m.tick+oracleLeaseTicks) * time.Nanosecond)
		if !ok || d.SubscriptionID != subscriber || d.MessageID != pub.id || d.Publisher != actor ||
			string(d.Payload) != pub.payload || d.DeliveryID == "" || d.Token == "" || !d.ExpiresAt.Equal(wantExpiry) {
			t.Fatalf("claim %q at tick %d: got %+v, ok=%v; want publication %+v expiring at %v", subscriber, m.tick, d, ok, pub, wantExpiry)
		}
		for _, previous := range m.receipts {
			if d.Token == previous.seen.Token || (d.DeliveryID == previous.seen.DeliveryID) != (slot == previous.slot) {
				t.Fatalf("claim %q at tick %d reused a token or changed a delivery identity: current=%+v previous=%+v", subscriber, m.tick, d.Lease, previous.seen)
			}
		}
		m.lastClaim[slot] = len(m.receipts)
		m.receipts = append(m.receipts, oracleReceipt{slot, m.tick, d.Lease})
		return
	}
	if ok {
		t.Fatalf("claim %q at tick %d: unexpected delivery %+v", subscriber, m.tick, d)
	}
}

func (m *inboxOracle) leaseActive(receipt int) bool {
	return m.tick-m.receipts[receipt].tick < oracleLeaseTicks
}

func (m *inboxOracle) settle(t *rapid.T, s *Service, actor identity.Principal, reject bool) {
	if len(m.receipts) == 0 {
		return
	}
	i := rapid.IntRange(0, len(m.receipts)-1).Draw(t, "receipt")
	r := m.receipts[i]
	var want error
	if m.settled[r.slot] || i != m.lastClaim[r.slot] || !m.leaseActive(i) {
		want = ErrStaleLease
	} else {
		m.settled[r.slot] = true
	}
	var got error
	if reject {
		got = s.Reject(t.Context(), actor, r.seen, "invalid payload")
	} else {
		got = s.Ack(t.Context(), actor, r.seen)
	}
	if !errors.Is(got, want) {
		t.Fatalf("settle receipt %d (reject=%v) at tick %d: got %v, want %v", i, reject, m.tick, got, want)
	}
}
