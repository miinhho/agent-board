package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/inbox"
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
	namespace string
	publisher identity.Principal
}

type oracleSubscriber struct {
	namespace string
	name      string
}

type oracleSubscription struct {
	owner identity.Principal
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
	seen inbox.Lease
}

type oracleSettlement struct {
	receipt           int
	token             int
	expiryOffset      int
	namespaceOverride string
}

const noOracleReceipt = -1

func newInboxOracle(t *rapid.T, root string) (*inboxOracle, *inbox.Service) {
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
	s, err := inbox.NewService(store, oracleLeaseTicks*time.Nanosecond, identity.Namespaces{})
	if err != nil {
		t.Logf("create Inbox service: %v", err)
		t.Fatal("could not create history service")
	}
	return m, s
}

func TestInboxRapidOracle(t *testing.T) {
	root := t.TempDir()
	rapid.Check(t, func(t *rapid.T) {
		// Keep these draws stable so the retained exact-expiry history still
		// replays. The scoped oracle varies namespaces and principals below.
		m, s := newInboxOracle(t, root)
		actor := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
		m.subscribe(t, s, actor, "primary", "first")
		m.publish(t, s, actor, "A", "first", "")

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
				m.publish(t, s, actor, id.Draw(t, "id"), topic.Draw(t, "topic"), payload.Draw(t, "payload"))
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
		namespaces := []string{"a", "b"}
		subjects := []string{"x", "y"}
		topics := []string{"p", "q"}
		namespace := rapid.IntRange(0, 1).Draw(t, "first namespace")
		subject := rapid.IntRange(0, 1).Draw(t, "first subject")
		topic := rapid.IntRange(0, 1).Draw(t, "first topic")
		owner := identity.Actor{Namespace: namespaces[namespace], Principal: identity.Principal{SubjectID: subjects[subject], Kind: identity.Workload}}
		neighbor := identity.Actor{Namespace: namespaces[1-namespace], Principal: owner.Principal}
		rival := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: subjects[1-subject], Kind: identity.Workload}}
		author, otherAuthor := owner, rival
		author.Kind, otherAuthor.Kind = identity.User, identity.User
		payloads := rapid.SampledFrom([]string{"", "one", "two"})
		payload := payloads.Draw(t, "first payload")
		settle := func(actor identity.Actor, receipt, token int, reject bool) {
			m.settle(t, s, actor, oracleSettlement{receipt: receipt, token: token, expiryOffset: 0}, reject)
		}

		// Force collisions across namespaces, subjects, and principal kinds
		// before random interleaving. Two coexisting leases make borrowing testable.
		m.subscribe(t, s, owner, "s", topics[topic])
		m.subscribe(t, s, neighbor, "s", topics[topic])
		m.subscribe(t, s, rival, "t", topics[topic])
		m.subscribe(t, s, rival, "s", topics[1-topic])
		m.subscribe(t, s, owner, "s", topics[1-topic])
		m.publish(t, s, author, "b", topics[1-topic], payload)
		m.publish(t, s, author, "z", topics[topic], payload)
		m.subscribe(t, s, owner, "u", topics[topic])
		m.publish(t, s, author, "z", topics[topic], payload)
		m.publish(t, s, owner, "z", topics[topic], payload)
		m.publish(t, s, otherAuthor, "z", topics[topic], payload)
		m.claim(t, s, author, "s")
		m.claim(t, s, rival, "s")
		m.claim(t, s, owner, "u")
		m.claim(t, s, neighbor, "s")
		neighborAuthor := identity.Actor{Namespace: neighbor.Namespace, Principal: author.Principal}
		m.publish(t, s, neighborAuthor, "z", topics[topic], "neighbor")
		foreign := m.claim(t, s, neighbor, "s")

		// Publication order differs from message ID order. While the first
		// lease is live, the second publication is the oldest eligible one.
		m.publish(t, s, rival, "a", topics[topic], payload)
		first := m.claim(t, s, owner, "s")
		second := m.claim(t, s, owner, "s")
		settle(neighbor, first, first, false)
		m.settle(t, s, neighbor, oracleSettlement{receipt: first, token: first, namespaceOverride: neighbor.Namespace}, true)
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

		namespaceGen := rapid.SampledFrom(namespaces)
		subjectGen := rapid.SampledFrom(subjects)
		kindGen := rapid.SampledFrom([]identity.Kind{identity.User, identity.Workload})
		principal := func(t *rapid.T) identity.Principal {
			return identity.Principal{SubjectID: subjectGen.Draw(t, "subject"), Kind: kindGen.Draw(t, "kind")}
		}
		consumer := func(t *rapid.T, key oracleSubscriber, namespace string) identity.Actor {
			if sub, exists := m.subscribers[key]; exists && rapid.Bool().Draw(t, "use owner") {
				return identity.Actor{Namespace: namespace, Principal: sub.owner}
			}
			return identity.Actor{Namespace: namespace, Principal: principal(t)}
		}
		names := rapid.SampledFrom([]string{"s", "t", "u"})
		topicGen := rapid.SampledFrom(topics)
		ids := rapid.SampledFrom([]string{"z", "a", "b", "c", "d"})
		settleDraw := func(t *rapid.T, reject bool) {
			input := m.drawSettlement(t)
			key := m.receipts[input.receipt].slot.subscriber
			if rapid.Bool().Draw(t, "override lease namespace") {
				input.namespaceOverride = namespaceGen.Draw(t, "lease namespace")
			}
			m.settle(t, s, consumer(t, key, namespaceGen.Draw(t, "namespace")), input, reject)
		}
		t.Repeat(map[string]func(*rapid.T){
			"subscribe": func(t *rapid.T) {
				actor := identity.Actor{Namespace: namespaceGen.Draw(t, "namespace"), Principal: principal(t)}
				m.subscribe(t, s, actor, names.Draw(t, "name"), topicGen.Draw(t, "topic"))
			},
			"publish": func(t *rapid.T) {
				actor := identity.Actor{Namespace: namespaceGen.Draw(t, "namespace"), Principal: principal(t)}
				m.publish(t, s, actor, ids.Draw(t, "id"), topicGen.Draw(t, "topic"), payloads.Draw(t, "payload"))
			},
			"claim": func(t *rapid.T) {
				key := oracleSubscriber{namespaceGen.Draw(t, "namespace"), names.Draw(t, "name")}
				m.claim(t, s, consumer(t, key, key.namespace), key.name)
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

func (m *inboxOracle) drain(t *rapid.T, s *inbox.Service) {
	// Expire all current leases, then observe every remaining delivery in
	// registration and publication order without settling any of them.
	for _, r := range m.receipts {
		m.tick = max(m.tick, r.tick+oracleLeaseTicks)
	}
	for _, key := range m.registrationOrder {
		actor := identity.Actor{Namespace: key.namespace, Principal: m.subscribers[key].owner}
		for m.claim(t, s, actor, key.name) != noOracleReceipt {
		}
	}
}

func (m *inboxOracle) subscription(actor identity.Actor, key oracleSubscriber) (oracleSubscription, error) {
	sub, exists := m.subscribers[key]
	switch {
	case actor.Kind != identity.Workload:
		return oracleSubscription{}, inbox.ErrPermissionDenied
	case !exists:
		return oracleSubscription{}, inbox.ErrNotFound
	case actor.Principal != sub.owner:
		return oracleSubscription{}, inbox.ErrPermissionDenied
	default:
		return sub, nil
	}
}

func (m *inboxOracle) subscribe(t *rapid.T, s *inbox.Service, actor identity.Actor, subscriber, topic string) {
	key := oracleSubscriber{actor.Namespace, subscriber}
	existing, want := m.subscription(actor, key)
	switch {
	case want == inbox.ErrNotFound:
		m.subscribers[key] = oracleSubscription{owner: actor.Principal, topic: topic, start: len(m.publications)}
		m.registrationOrder = append(m.registrationOrder, key)
		want = nil
	case want == nil && existing.topic != topic:
		want = inbox.ErrConflict
	}
	if err := s.Subscribe(t.Context(), actor, inbox.SubscribeRequest{Topic: topic, SubscriptionID: subscriber}); !errors.Is(err, want) {
		t.Logf("subscribe %+v as %+v to %q: got %v, want %v", key, actor, topic, err, want)
		t.Fatal("subscribe returned the wrong error")
	}
}

func (m *inboxOracle) publish(t *rapid.T, s *inbox.Service, actor identity.Actor, id, topic, payload string) {
	pub := oraclePublication{id: id, topic: topic, payload: payload, namespace: actor.Namespace, publisher: actor.Principal}
	var want error
	found := false
	for _, entry := range m.publications {
		if entry.namespace != pub.namespace || entry.id != pub.id {
			continue
		}
		found = true
		if entry != pub {
			want = inbox.ErrConflict
		}
		break
	}
	if !found {
		m.publications = append(m.publications, pub)
	}
	if err := s.Publish(t.Context(), actor, inbox.PublishRequest{Topic: topic, MessageID: id, Payload: []byte(payload)}); !errors.Is(err, want) {
		t.Logf("publish %+v: got %v, want %v", pub, err, want)
		t.Fatal("publish returned the wrong error")
	}
}

func (m *inboxOracle) claim(t *rapid.T, s *inbox.Service, actor identity.Actor, subscriber string) int {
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
		if pub.namespace != key.namespace || pub.topic != sub.topic || m.settled[slot] {
			continue
		}
		if last, alreadyClaimed := m.lastClaim[slot]; alreadyClaimed && m.leaseActive(last) {
			continue
		}
		wantExpiry := oracleEpoch.Add(time.Duration(m.tick+oracleLeaseTicks) * time.Nanosecond)
		if !ok || d.Namespace != pub.namespace || d.SubscriptionID != subscriber || d.MessageID != pub.id || d.Publisher != pub.publisher ||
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

func (m *inboxOracle) settle(t *rapid.T, s *inbox.Service, actor identity.Actor, input oracleSettlement, reject bool) {
	r := m.receipts[input.receipt]
	key := oracleSubscriber{actor.Namespace, r.slot.subscriber.name}
	leaseNamespace := r.slot.subscriber.namespace
	if input.namespaceOverride != "" {
		leaseNamespace = input.namespaceOverride
		r.seen.Namespace = input.namespaceOverride
	}
	var want error
	if leaseNamespace != actor.Namespace {
		want = inbox.ErrPermissionDenied
	} else {
		_, want = m.subscription(actor, key)
	}
	if want == nil {
		current, outstanding := m.lastClaim[r.slot]
		switch {
		case key != r.slot.subscriber || m.settled[r.slot] || !outstanding || input.token != current:
			want = inbox.ErrStaleLease
		case !m.leaseActive(current):
			// An observed expiry revokes the matching receipt even if the
			// clock later moves backward.
			delete(m.lastClaim, r.slot)
			want = inbox.ErrStaleLease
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
