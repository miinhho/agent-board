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
		t.Repeat(map[string]func(*rapid.T){
			"subscribe": func(t *rapid.T) {
				m.subscribe(t, s, actor, subscriber.Draw(t, "subscriber"), topic.Draw(t, "topic"))
			},
			"publish": func(t *rapid.T) {
				m.publish(t, s, actor, oraclePublication{id.Draw(t, "id"), topic.Draw(t, "topic"), payload.Draw(t, "payload")})
			},
			"claim":   func(t *rapid.T) { m.claim(t, s, actor, subscriber.Draw(t, "subscriber")) },
			"advance": func(t *rapid.T) { m.tick += rapid.IntRange(1, 4).Draw(t, "ticks") },
			"rewind":  func(t *rapid.T) { m.tick -= rapid.IntRange(1, 4).Draw(t, "ticks") },
			"ack":     func(t *rapid.T) { m.settle(t, s, actor, false) },
			"reject":  func(t *rapid.T) { m.settle(t, s, actor, true) },
		})
		// Once every lease has expired, the entire unsettled backlog
		// must still be claimable in publication order for each subscriber.
		for _, r := range m.receipts {
			m.tick = max(m.tick, r.tick+oracleLeaseTicks)
		}
		for _, subscriber := range []string{"primary", "backup"} {
			for {
				before := len(m.receipts)
				m.claim(t, s, actor, subscriber)
				if before == len(m.receipts) {
					break
				}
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
			t.Fatalf("claim absent subscription %q: message=%q, ok=%v, err=%v", subscriber, d.MessageID, ok, err)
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
			t.Logf("claim %q at tick %d: got %+v, ok=%v; want publication %+v expiring at %v", subscriber, m.tick, d, ok, pub, wantExpiry)
			t.Fatal("claim did not return the first eligible publication with a fresh lease")
		}
		for _, previous := range m.receipts {
			if d.Token == previous.seen.Token || (d.DeliveryID == previous.seen.DeliveryID) != (slot == previous.slot) {
				t.Fatal("claim reused a token or changed a delivery identity")
			}
		}
		m.lastClaim[slot] = len(m.receipts)
		m.receipts = append(m.receipts, oracleReceipt{slot, m.tick, d.Lease})
		return
	}
	if ok {
		t.Fatalf("claim %q at tick %d: unexpected message %q", subscriber, m.tick, d.MessageID)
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
	token := i
	if rapid.Bool().Draw(t, "borrow a receipt token") {
		token = rapid.IntRange(0, len(m.receipts)-1).Draw(t, "token source")
		r.seen.Token = m.receipts[token].seen.Token
	}
	var want error
	current, outstanding := m.lastClaim[r.slot]
	switch {
	case m.settled[r.slot] || !outstanding || token != current:
		want = ErrStaleLease
	case !m.leaseActive(token):
		// Once settlement observes expiry, rolling the clock back must
		// neither resurrect this token nor delay a fresh claim.
		delete(m.lastClaim, r.slot)
		want = ErrStaleLease
	default:
		m.settled[r.slot] = true
	}
	// ExpiresAt is informational. A consumer can report any timestamp.
	r.seen.ExpiresAt = oracleEpoch.Add(time.Duration(m.tick+rapid.IntRange(-1, 1).Draw(t, "reported expiry offset")) * time.Nanosecond)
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
