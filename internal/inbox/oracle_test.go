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

// The model derives deliveries from an append-only publication log and the
// subscriptions' registration positions. Delivery IDs and tokens are opaque
// observations; model slots and receipt indices determine eligibility.
type inboxOracle struct {
	tick              int
	publications      []oraclePublication
	subscribers       map[oracleSubscriber]oracleSubscription
	registrationOrder []oracleSubscriber
	receipts          []oracleReceipt
	lastClaim         map[oracleSlot]int
	settled           map[oracleSlot]bool
}

type oraclePublication struct {
	id        string
	topic     string
	payload   string
	publisher identity.Actor
}

type oracleSubscriber struct {
	scope string
	name  string
}

type oracleSubscription struct {
	owner identity.Actor
	topic string
	start int
}

type oracleSlot struct {
	subscriber oracleSubscriber
	entry      int
}

type oracleReceipt struct {
	slot oracleSlot
	tick int
	seen Lease
}

type oracleSettlement struct {
	receipt      int
	token        int
	expiryOffset int
}

const noOracleReceipt = -1

func newInboxOracle(t *rapid.T, root string) (*inboxOracle, *Service) {
	path, err := os.MkdirTemp(root, "history-")
	if err != nil {
		t.Logf("create SQLite history directory: %v", err)
		t.Fatal("could not create history directory")
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(path); err != nil {
			t.Logf("delete SQLite history directory: %v", err)
			t.Error("could not delete history directory")
		}
	})
	store, err := OpenSQLite(t.Context(), filepath.Join(path, "events.sqlite"))
	if err != nil {
		t.Logf("open SQLite history: %v", err)
		t.Fatal("could not open history database")
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Logf("close SQLite history: %v", err)
			t.Error("could not close history database")
		}
	})
	m := &inboxOracle{
		subscribers: make(map[oracleSubscriber]oracleSubscription),
		lastClaim:   make(map[oracleSlot]int),
		settled:     make(map[oracleSlot]bool),
	}
	store.now = func() time.Time { return oracleEpoch.Add(time.Duration(m.tick) * time.Nanosecond) }
	s, err := NewService(store, oracleLeaseTicks*time.Nanosecond)
	if err != nil {
		t.Logf("create Inbox service: %v", err)
		t.Fatal("could not create history service")
	}
	return m, s
}

func TestInboxRapidOracle(t *testing.T) {
	root := t.TempDir()
	rapid.Check(t, func(t *rapid.T) {
		// Keep this generator's draws compatible with the exact-expiry failfile.
		m, s := newInboxOracle(t, root)
		actor := identity.Actor{Namespace: "tenant", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
		m.subscribe(t, s, actor, "primary", "first")
		m.publish(t, s, oraclePublication{id: "A", topic: "first", publisher: actor})

		topic := rapid.SampledFrom([]string{"first", "second"})
		subscriber := rapid.SampledFrom([]string{"primary", "backup"})
		id := rapid.SampledFrom([]string{"A", "B", "C", "D", "E"})
		payload := rapid.SampledFrom([]string{"", "one", "two"})
		settle := func(t *rapid.T, reject bool) {
			if len(m.receipts) != 0 {
				m.settle(t, s, actor, m.drawSettlement(t), reject)
			}
		}
		t.Repeat(map[string]func(*rapid.T){
			"subscribe": func(t *rapid.T) {
				m.subscribe(t, s, actor, subscriber.Draw(t, "subscriber"), topic.Draw(t, "topic"))
			},
			"publish": func(t *rapid.T) {
				m.publish(t, s, oraclePublication{
					id: id.Draw(t, "id"), topic: topic.Draw(t, "topic"), payload: payload.Draw(t, "payload"), publisher: actor,
				})
			},
			"claim":   func(t *rapid.T) { m.claim(t, s, actor, subscriber.Draw(t, "subscriber")) },
			"advance": func(t *rapid.T) { m.tick += rapid.IntRange(1, 4).Draw(t, "ticks") },
			"rewind":  func(t *rapid.T) { m.tick -= rapid.IntRange(1, 4).Draw(t, "ticks") },
			"ack":     func(t *rapid.T) { settle(t, false) },
			"reject":  func(t *rapid.T) { settle(t, true) },
		})
		m.drain(t, s)
		if _, exists := m.subscribers[oracleSubscriber{actor.Namespace, "backup"}]; !exists {
			m.claim(t, s, actor, "backup")
		}
	})
}

func TestInboxRapidScopedOracle(t *testing.T) {
	root := t.TempDir()
	rapid.Check(t, func(t *rapid.T) {
		m, s := newInboxOracle(t, root)
		scopes := []string{"a", "b"}
		subjects := []string{"x", "y"}
		topics := []string{"p", "q"}
		scope := rapid.IntRange(0, 1).Draw(t, "first scope")
		subject := rapid.IntRange(0, 1).Draw(t, "first subject")
		topic := rapid.IntRange(0, 1).Draw(t, "first topic")
		owner := identity.Actor{Namespace: scopes[scope], Principal: identity.Principal{SubjectID: subjects[subject], Kind: identity.Workload}}
		neighbor := identity.Actor{Namespace: scopes[1-scope], Principal: identity.Principal{SubjectID: subjects[subject], Kind: identity.Workload}}
		rival := identity.Actor{Namespace: scopes[scope], Principal: identity.Principal{SubjectID: subjects[1-subject], Kind: identity.Workload}}
		author, otherAuthor := owner, rival
		author.Kind, otherAuthor.Kind = identity.User, identity.User
		payloads := rapid.SampledFrom([]string{"", "one", "two"})
		payload := payloads.Draw(t, "first payload")
		publish := func(t *rapid.T, actor identity.Actor, id, topic, payload string) {
			m.publish(t, s, oraclePublication{id: id, topic: topic, payload: payload, publisher: actor})
		}
		settle := func(actor identity.Actor, receipt, token int, reject bool) {
			m.settle(t, s, actor, oracleSettlement{receipt: receipt, token: token, expiryOffset: 0}, reject)
		}

		// Force collisions across scopes, subjects, and principal kinds before
		// random interleaving. Two coexisting leases make borrowing testable.
		m.subscribe(t, s, owner, "s", topics[topic])
		m.subscribe(t, s, neighbor, "s", topics[topic])
		m.subscribe(t, s, rival, "t", topics[topic])
		m.subscribe(t, s, rival, "s", topics[1-topic])
		m.subscribe(t, s, owner, "s", topics[1-topic])
		publish(t, author, "b", topics[1-topic], payload)
		publish(t, author, "z", topics[topic], payload)
		m.subscribe(t, s, owner, "u", topics[topic])
		publish(t, author, "z", topics[topic], payload)
		publish(t, owner, "z", topics[topic], payload)
		publish(t, otherAuthor, "z", topics[topic], payload)
		m.claim(t, s, author, "s")
		m.claim(t, s, rival, "s")
		m.claim(t, s, owner, "u")
		m.claim(t, s, neighbor, "s")
		publish(t, neighbor, "z", topics[topic], "neighbor")
		foreign := m.claim(t, s, neighbor, "s")

		// Publication order differs from message ID order. While the first
		// lease is live, the second publication is the oldest eligible one.
		publish(t, rival, "a", topics[topic], payload)
		first := m.claim(t, s, owner, "s")
		second := m.claim(t, s, owner, "s")
		settle(neighbor, first, first, false)
		settle(owner, first, second, true)
		m.tick += oracleLeaseTicks - 1
		m.claim(t, s, owner, "s")
		settle(owner, second, second, true)
		settle(owner, second, second, false)
		m.tick++
		settle(neighbor, foreign, foreign, false)
		fresh := m.claim(t, s, owner, "s")
		settle(owner, first, first, false)
		m.tick--
		settle(neighbor, foreign, foreign, false)
		m.claim(t, s, neighbor, "s")
		settle(owner, fresh, fresh, false)

		scopeGen := rapid.SampledFrom(scopes)
		subjectGen := rapid.SampledFrom(subjects)
		kindGen := rapid.SampledFrom([]identity.Kind{identity.User, identity.Workload})
		actor := func(t *rapid.T, scope string) identity.Actor {
			return identity.Actor{Namespace: scope, Principal: identity.Principal{SubjectID: subjectGen.Draw(t, "subject"), Kind: kindGen.Draw(t, "kind")}}
		}
		consumer := func(t *rapid.T, key oracleSubscriber, crossScope bool) identity.Actor {
			if sub, exists := m.subscribers[key]; exists && rapid.Bool().Draw(t, "use owner") {
				return sub.owner
			}
			scope := key.scope
			if crossScope {
				scope = scopeGen.Draw(t, "scope")
			}
			return actor(t, scope)
		}
		names := rapid.SampledFrom([]string{"s", "t", "u"})
		topicGen := rapid.SampledFrom(topics)
		ids := rapid.SampledFrom([]string{"z", "a", "b", "c", "d"})
		settleDraw := func(t *rapid.T, reject bool) {
			input := m.drawSettlement(t)
			key := m.receipts[input.receipt].slot.subscriber
			m.settle(t, s, consumer(t, key, true), input, reject)
		}
		t.Repeat(map[string]func(*rapid.T){
			"subscribe": func(t *rapid.T) {
				m.subscribe(t, s, actor(t, scopeGen.Draw(t, "scope")), names.Draw(t, "name"), topicGen.Draw(t, "topic"))
			},
			"publish": func(t *rapid.T) {
				publish(t, actor(t, scopeGen.Draw(t, "scope")), ids.Draw(t, "id"), topicGen.Draw(t, "topic"), payloads.Draw(t, "payload"))
			},
			"claim": func(t *rapid.T) {
				key := oracleSubscriber{scopeGen.Draw(t, "scope"), names.Draw(t, "name")}
				m.claim(t, s, consumer(t, key, false), key.name)
			},
			"clock": func(t *rapid.T) {
				i := rapid.IntRange(0, len(m.receipts)-1).Draw(t, "receipt")
				m.tick = m.receipts[i].tick + oracleLeaseTicks + rapid.IntRange(-1, 1).Draw(t, "expiry offset")
			},
			"ack":    func(t *rapid.T) { settleDraw(t, false) },
			"reject": func(t *rapid.T) { settleDraw(t, true) },
		})
		m.drain(t, s)
	})
}

func (m *inboxOracle) drain(t *rapid.T, s *Service) {
	// Expire all current leases, then observe every remaining delivery in
	// registration and publication order without settling any of them.
	for _, r := range m.receipts {
		m.tick = max(m.tick, r.tick+oracleLeaseTicks)
	}
	for _, key := range m.registrationOrder {
		for m.claim(t, s, m.subscribers[key].owner, key.name) != noOracleReceipt {
		}
	}
}

func (m *inboxOracle) subscription(actor identity.Actor, key oracleSubscriber) (oracleSubscription, error) {
	sub, exists := m.subscribers[key]
	switch {
	case actor.Kind != identity.Workload:
		return oracleSubscription{}, ErrPermissionDenied
	case !exists:
		return oracleSubscription{}, ErrNotFound
	case actor != sub.owner:
		return oracleSubscription{}, ErrPermissionDenied
	default:
		return sub, nil
	}
}

func (m *inboxOracle) subscribe(t *rapid.T, s *Service, actor identity.Actor, subscriber, topic string) {
	key := oracleSubscriber{actor.Namespace, subscriber}
	existing, want := m.subscription(actor, key)
	switch {
	case want == ErrNotFound:
		m.subscribers[key] = oracleSubscription{owner: actor, topic: topic, start: len(m.publications)}
		m.registrationOrder = append(m.registrationOrder, key)
		want = nil
	case want == nil && existing.topic != topic:
		want = ErrConflict
	}
	if err := s.Subscribe(t.Context(), actor, SubscribeRequest{Topic: topic, SubscriptionID: subscriber}); !errors.Is(err, want) {
		t.Logf("subscribe %+v as %+v to %q: got %v, want %v", key, actor, topic, err, want)
		t.Fatal("subscribe returned the wrong error")
	}
}

func (m *inboxOracle) publish(t *rapid.T, s *Service, pub oraclePublication) {
	var want error
	found := false
	for _, entry := range m.publications {
		if entry.publisher.Namespace != pub.publisher.Namespace || entry.id != pub.id {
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
	if err := s.Publish(t.Context(), pub.publisher, PublishRequest{Topic: pub.topic, MessageID: pub.id, Payload: []byte(pub.payload)}); !errors.Is(err, want) {
		t.Logf("publish %+v: got %v, want %v", pub, err, want)
		t.Fatal("publish returned the wrong error")
	}
}

func (m *inboxOracle) claim(t *rapid.T, s *Service, actor identity.Actor, subscriber string) int {
	key := oracleSubscriber{actor.Namespace, subscriber}
	sub, want := m.subscription(actor, key)
	d, ok, err := s.Claim(t.Context(), actor, subscriber)
	if !errors.Is(err, want) {
		t.Logf("claim %+v as %+v: delivery=%+v, ok=%v, got %v, want %v", key, actor, d, ok, err, want)
		t.Fatal("claim returned the wrong error")
	}
	if want != nil {
		if ok {
			t.Logf("claim %+v as %+v: delivery=%+v, err=%v", key, actor, d, err)
			t.Fatal("claim returned a delivery for an inaccessible subscription")
		}
		return noOracleReceipt
	}

	for offset, pub := range m.publications[sub.start:] {
		slot := oracleSlot{key, sub.start + offset}
		if pub.publisher.Namespace != key.scope || pub.topic != sub.topic || m.settled[slot] {
			continue
		}
		if last, alreadyClaimed := m.lastClaim[slot]; alreadyClaimed && m.leaseActive(last) {
			continue
		}
		wantExpiry := oracleEpoch.Add(time.Duration(m.tick+oracleLeaseTicks) * time.Nanosecond)
		if !ok || d.SubscriptionID != subscriber || d.MessageID != pub.id || d.Publisher != pub.publisher ||
			string(d.Payload) != pub.payload || d.DeliveryID == "" || d.Token == "" || !d.ExpiresAt.Equal(wantExpiry) {
			t.Logf("claim %+v at tick %d: got %+v, ok=%v; want publication %+v expiring at %v", key, m.tick, d, ok, pub, wantExpiry)
			t.Fatal("claim did not return the first eligible publication with a fresh lease")
		}
		for _, previous := range m.receipts {
			if d.Token == previous.seen.Token || (d.DeliveryID == previous.seen.DeliveryID) != (slot == previous.slot) {
				t.Fatal("claim reused a token or changed a delivery identity")
			}
		}
		m.lastClaim[slot] = len(m.receipts)
		m.receipts = append(m.receipts, oracleReceipt{slot, m.tick, d.Lease})
		return m.lastClaim[slot]
	}
	if ok {
		t.Logf("claim %+v at tick %d: unexpected delivery %+v", key, m.tick, d)
		t.Fatal("claim returned a delivery when none was eligible")
	}
	return noOracleReceipt
}

func (m *inboxOracle) leaseActive(receipt int) bool {
	return m.tick-m.receipts[receipt].tick < oracleLeaseTicks
}

func (m *inboxOracle) drawSettlement(t *rapid.T) oracleSettlement {
	i := rapid.IntRange(0, len(m.receipts)-1).Draw(t, "receipt")
	token := i
	if rapid.Bool().Draw(t, "borrow a receipt token") {
		token = rapid.IntRange(0, len(m.receipts)-1).Draw(t, "token source")
	}
	return oracleSettlement{receipt: i, token: token, expiryOffset: rapid.IntRange(-1, 1).Draw(t, "reported expiry offset")}
}

func (m *inboxOracle) settle(t *rapid.T, s *Service, actor identity.Actor, input oracleSettlement, reject bool) {
	r := m.receipts[input.receipt]
	key := oracleSubscriber{actor.Namespace, r.slot.subscriber.name}
	_, want := m.subscription(actor, key)
	if want == nil {
		current, outstanding := m.lastClaim[r.slot]
		switch {
		case key != r.slot.subscriber || m.settled[r.slot] || !outstanding || input.token != current:
			want = ErrStaleLease
		case !m.leaseActive(current):
			// An observed expiry revokes the matching receipt even if the
			// clock later moves backward.
			delete(m.lastClaim, r.slot)
			want = ErrStaleLease
		default:
			m.settled[r.slot] = true
		}
	}
	r.seen.Token = m.receipts[input.token].seen.Token
	// ExpiresAt is informational. A consumer can report any timestamp.
	r.seen.ExpiresAt = oracleEpoch.Add(time.Duration(m.tick+input.expiryOffset) * time.Nanosecond)
	var got error
	if reject {
		got = s.Reject(t.Context(), actor, r.seen, "invalid payload")
	} else {
		got = s.Ack(t.Context(), actor, r.seen)
	}
	if !errors.Is(got, want) {
		t.Logf("settle %+v as %+v (receipt=%d, token source=%d, reject=%v) at tick %d: got %v, want %v",
			key, actor, input.receipt, input.token, reject, m.tick, got, want)
		t.Fatal("settlement returned the wrong error")
	}
}
