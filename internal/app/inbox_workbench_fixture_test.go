package app

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
)

// Launched only by the built Web UI test. Credentials cross the test process
// boundary in a private file; the control listener never receives a bearer.
func TestSelectedInboxWorkbenchFixture(t *testing.T) {
	ready := os.Getenv("AGENT_BOARD_INBOX_FIXTURE_READY")
	if ready == "" {
		t.Skip("requires the built Web UI fixture launcher")
	}
	dir := filepath.Dir(ready)
	ctx := t.Context()
	authority, err := access.OpenSQLite(ctx, filepath.Join(dir, "authority.sqlite"))
	mustWork(t, err)
	closeAuthority := sync.OnceFunc(func() { mustWork(t, authority.Close()) })
	t.Cleanup(closeAuthority)
	admin := bootstrapInboxAuthority(t, authority)
	for _, scope := range []string{"selected", "foreign", "empty"} {
		_, err = authority.CreateNamespace(ctx, admin, "fixture-"+scope, scope)
		mustWork(t, err)
	}
	operator := addInboxAuthorityPrincipal(t, authority, admin, "inbox-operator", identity.User, "selected", access.Operator)
	_, err = authority.SetAssignment(ctx, admin, "operator-empty", operator, "empty", access.Operator)
	mustWork(t, err)
	member := addInboxAuthorityPrincipal(t, authority, admin, "inbox-member", identity.User, "selected", access.Member)
	for i := range 52 {
		addInboxAuthorityPrincipal(t, authority, admin, fmt.Sprintf("workload-%03d", i), identity.Workload, "selected", access.Member)
	}
	const long = "workload-z-long-abcdefghijklmnopqrstuvwxyz-01234567890123456789-exact"
	target := addInboxAuthorityPrincipal(t, authority, admin, long, identity.Workload, "selected", access.Member)
	addInboxAuthorityPrincipal(t, authority, admin, "workload-z-long-abcdefghijklmnopqrstuvwxyz-01234567890123456788-exact", identity.Workload, "selected", access.Member)
	disabled := addInboxAuthorityPrincipal(t, authority, admin, "workload-disabled", identity.Workload, "selected", access.Member)
	_, err = authority.DisablePrincipal(ctx, admin, "disable-fixture", disabled)
	mustWork(t, err)
	addInboxAuthorityPrincipal(t, authority, admin, "workload-foreign", identity.Workload, "foreign", access.Member)

	issue := func(principal identity.Principal, label string) string {
		issued, err := authority.IssueCredential(ctx, admin, label, principal, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: label}, nil
		})
		mustWork(t, err)
		return issued.Bearer
	}
	operatorToken := issue(operator, "operator-first")
	replacementToken := issue(operator, "operator-replacement")
	memberToken := issue(member, "member")

	issuer, signer := writeTestTLSIssuer(t, dir, "workbench-receiver")
	writeSplitTLSLeaf(t, dir, "workbench-receiver", "localhost", issuer, signer)
	serverCert, err := tls.LoadX509KeyPair(filepath.Join(dir, "workbench-receiver-leaf.pem"), filepath.Join(dir, "workbench-receiver-key.pem"))
	mustWork(t, err)
	var decisions inboxAuthority = authority
	outage := closeAuthority
	switch os.Getenv("AGENT_BOARD_INBOX_FIXTURE_TOPOLOGY") {
	case "joined":
	case "split":
		certs := inboxAuthorityTLS(t, dir)
		private, err := accessrpc.NewInboxAdmissionServer(authority, certs.accessServer, certs.enrolled.Leaf)
		mustWork(t, err)
		address, stop := serveInboxGRPC(t, private)
		outage = stop
		client, err := accessrpc.NewInboxAdmissionClient(address, authority.AuthorityID(), &tls.Config{
			RootCAs: certs.roots, ServerName: "access.test", Certificates: []tls.Certificate{certs.enrolled},
		})
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, client.Close()) })
		decisions = client
	default:
		t.Fatal("expected a joined or split Inbox fixture")
	}
	witness := &workbenchInboxWitness{inboxAuthority: decisions, labels: map[string]string{
		operatorToken: "operator-first", replacementToken: "operator-replacement", memberToken: "member", admin: "admin",
	}}
	storePath := filepath.Join(dir, "inbox.sqlite")
	store, err := inbox.OpenSQLite(ctx, storePath)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	server, err := newSelectedInboxServer(&tls.Config{Certificates: []tls.Certificate{serverCert}}, store, time.Minute, authority.AuthorityID(), witness)
	mustWork(t, err)
	endpoint, _ := serveInboxGRPC(t, server)
	_, port, err := net.SplitHostPort(endpoint)
	mustWork(t, err)
	db := selectedFixtureDB(t, storePath)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, _ *http.Request) { witness.events(w) })
	mux.HandleFunc("GET /subscriptions", func(w http.ResponseWriter, r *http.Request) {
		rows, err := db.QueryContext(r.Context(), "SELECT name, workload_id FROM inbox_subscriptions WHERE namespace = ? ORDER BY name", "selected")
		if err != nil {
			http.Error(w, "read Inbox subscriptions", http.StatusInternalServerError)
			return
		}
		defer func() {
			if err := rows.Close(); err != nil {
				t.Errorf("close Inbox subscriptions rows: %v", err)
			}
		}()
		assignments := make(map[string]string)
		for rows.Next() {
			var id, workload string
			if err := rows.Scan(&id, &workload); err != nil {
				http.Error(w, "read Inbox assignment", http.StatusInternalServerError)
				return
			}
			assignments[id] = workload
		}
		if rows.Err() != nil {
			http.Error(w, "read Inbox assignments", http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(assignments)
	})
	mux.HandleFunc("POST /assignment/{change}", func(w http.ResponseWriter, r *http.Request) {
		var err error
		switch r.PathValue("change") {
		case "revoke":
			_, err = authority.RemoveAssignment(r.Context(), admin, "revoke-selected-workload", target, "selected")
		case "restore":
			_, err = authority.SetAssignment(r.Context(), admin, "restore-selected-workload", target, "selected", access.Member)
		default:
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, "change selected workload assignment", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /downgrade-operator", func(w http.ResponseWriter, r *http.Request) {
		if _, err := authority.SetAssignment(r.Context(), admin, "downgrade-fixture-operator", operator, "selected", access.Member); err != nil {
			http.Error(w, "downgrade Inbox operator", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /hold-registration", func(w http.ResponseWriter, _ *http.Request) {
		if !witness.arm() {
			http.Error(w, "invalid or already armed fixture barrier", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /access-outage", func(w http.ResponseWriter, _ *http.Request) {
		outage()
		if !witness.release() {
			http.Error(w, "fixture barrier was not reached", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	var control net.ListenConfig
	listener, err := control.Listen(ctx, "tcp4", "127.0.0.1:0")
	mustWork(t, err)
	httpServer := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	served := make(chan error, 1)
	go func() { served <- httpServer.Serve(listener) }()
	t.Cleanup(func() {
		mustWork(t, httpServer.Close())
		if err := <-served; err != http.ErrServerClosed {
			mustWork(t, err)
		}
	})

	values, err := json.Marshal(map[string]string{
		"endpoint": net.JoinHostPort("localhost", port), "authorityId": authority.AuthorityID(),
		"ca": filepath.Join(dir, "workbench-receiver-ca.pem"), "control": "http://" + listener.Addr().String(),
		"operator": operatorToken, "replacement": replacementToken, "member": memberToken, "admin": admin, "workload": long,
	})
	mustWork(t, err)
	mustWork(t, os.WriteFile(ready+".tmp", values, 0o600))
	mustWork(t, os.Rename(ready+".tmp", ready))
	fmt.Println("selected Inbox fixture ready")
	_, err = io.Copy(io.Discard, os.Stdin)
	mustWork(t, err)
}

type workbenchInboxEvent struct {
	Method string `json:"method"`
	Bearer string `json:"credential"`
	Phase  string `json:"phase"`
	Scope  string `json:"scope,omitempty"`
	Detail string `json:"detail,omitempty"`
	Next   string `json:"next,omitempty"`
	OK     bool   `json:"ok"`
}

type workbenchInboxBarrier struct {
	reached bool
	release chan struct{}
}

type workbenchInboxWitness struct {
	inboxAuthority
	labels  map[string]string
	mu      sync.Mutex
	log     []workbenchInboxEvent
	barrier *workbenchInboxBarrier
}

func (w *workbenchInboxWitness) events(response http.ResponseWriter) {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = json.NewEncoder(response).Encode(w.log)
}

func (w *workbenchInboxWitness) arm() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.barrier != nil {
		return false
	}
	w.barrier = &workbenchInboxBarrier{release: make(chan struct{})}
	return true
}

func (w *workbenchInboxWitness) release() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.barrier == nil || !w.barrier.reached {
		return false
	}
	close(w.barrier.release)
	w.barrier = nil
	return true
}

func (w *workbenchInboxWitness) record(ctx context.Context, bearer, phase, scope, detail, next string, err error) {
	method, _ := grpc.Method(ctx)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.log = append(w.log, workbenchInboxEvent{Method: method, Bearer: w.labels[bearer], Phase: phase, Scope: scope, Detail: detail, Next: next, OK: err == nil})
}

func (w *workbenchInboxWitness) holdRegistration(ctx context.Context, bearer, scope string) error {
	w.mu.Lock()
	barrier := w.barrier
	if barrier == nil || barrier.reached {
		w.mu.Unlock()
		return nil
	}
	barrier.reached = true
	w.mu.Unlock()
	w.record(ctx, bearer, "register-admission", scope, "", "", nil)
	select {
	case <-barrier.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *workbenchInboxWitness) GetInboxCaller(ctx context.Context, bearer string) (access.InboxCaller, error) {
	caller, err := w.inboxAuthority.GetInboxCaller(ctx, bearer)
	w.record(ctx, bearer, "decision", "", "", "", err)
	return caller, err
}

func (w *workbenchInboxWitness) AdmitInbox(ctx context.Context, bearer, scope string) (access.InboxAdmission, error) {
	decision, err := w.inboxAuthority.AdmitInbox(ctx, bearer, scope)
	w.record(ctx, bearer, "decision", scope, "", "", err)
	return decision, err
}

func (w *workbenchInboxWitness) ListInboxWorkloads(ctx context.Context, bearer, scope string, request access.PageRequest[string]) (access.Page[string, string], error) {
	page, err := w.inboxAuthority.ListInboxWorkloads(ctx, bearer, scope, request)
	w.record(ctx, bearer, "decision", scope, request.After, page.Next, err)
	return page, err
}

func (w *workbenchInboxWitness) AdmitInboxRegistration(ctx context.Context, bearer, scope, workload string) (identity.Actor, error) {
	if err := w.holdRegistration(ctx, bearer, scope); err != nil {
		return identity.Actor{}, err
	}
	actor, err := w.inboxAuthority.AdmitInboxRegistration(ctx, bearer, scope, workload)
	w.record(ctx, bearer, "decision", scope, workload, "", err)
	return actor, err
}
