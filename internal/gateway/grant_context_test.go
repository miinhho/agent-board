package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

func TestConfiguredGrantContext(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			store, db := openGrantTestStore(t, newGrantTestStore(t, backend))
			t.Cleanup(func() { requireGrantOK(t, db.Close()) })
			op, other, caller := grantTestActors()
			svc := grantTestService(store)
			grant := func(actor identity.Actor, permission string, kind identity.Kind, subject string) {
				requireGrantOK(t, svc.SetGrant(ctx, actor, Grant{Kind: kind, Permission: permission, SubjectID: subject}, true))
			}
			for _, actor := range []identity.Actor{op, other} {
				seedGrantTestPublication(t, svc, actor)
			}
			grant(op, "legacy", identity.User, "Ada")
			grant(op, "legacy", identity.User, caller.SubjectID)
			grant(op, "legacy", identity.Workload, "Ada")
			grant(op, "versioned", identity.User, "versioned-caller")
			grant(op, "changed", identity.User, "new-grantee")
			grant(other, "legacy", identity.User, "different-namespace")
			for _, revision := range []string{"r1", "r2"} {
				requireGrantOK(t, svc.PutCapability(ctx, op, Capability{
					ID: "command", Revision: revision, Permission: "command-" + revision,
					Command: &CommandTarget{ID: "provider", Revision: "frozen"}, InputSchema: grantTestSchema, OutputSchema: grantTestSchema,
				}))
				grant(op, "command-"+revision, identity.Workload, revision)
			}
			requireGrantOK(t, svc.PutUpstream(ctx, op, Upstream{ID: "agent-peer", Protocol: A2A, Endpoint: "https://example.test/agent"}))
			agent := Capability{ID: "agent", Protocol: A2A, UpstreamID: "agent-peer", Permission: "agent-permission"}
			requireGrantOK(t, svc.PutCapability(ctx, op, agent))
			grant(op, agent.Permission, identity.User, "old-agent")
			grant(op, agent.Permission, identity.Workload, "agent-worker")
			grant(op, "agent-updated", identity.User, "new-agent")

			read := func(actor identity.Actor, src ConfiguredGrantSource, size int, token string, wantErr error) ConfiguredGrantPage {
				t.Helper()
				page, err := svc.ReadConfiguredGrantContext(ctx, actor, src, size, token)
				if !errors.Is(err, wantErr) {
					t.Fatalf("grant context: got error %v, want %v", err, wantErr)
				}
				if wantErr != nil && (page.Permission != "" || len(page.Principals) != 0 || page.NextPageToken != "") {
					t.Fatalf("error returned configured grant metadata: %+v", page)
				}
				return page
			}
			legacy := BindingGrantSource("publication", "Same", "mcp", "")
			page := read(op, legacy, 2, "", nil)
			assertGrantPage(t, page, "legacy", true,
				ConfiguredGrantPrincipal{identity.User, "Ada"}, ConfiguredGrantPrincipal{identity.User, caller.SubjectID})
			token := page.NextPageToken
			assertGrantPage(t, read(op, legacy, 2, token, nil), "legacy", false, ConfiguredGrantPrincipal{identity.Workload, "Ada"})
			assertGrantPage(t, read(other, legacy, 2, "", nil), "legacy", false, ConfiguredGrantPrincipal{identity.User, "different-namespace"})
			read(other, legacy, 2, token, ErrInvalid)
			read(op, BindingGrantSource("other-publication", "Same", "mcp", ""), 2, token, ErrInvalid)
			versioned := BindingGrantSource("publication", "same", "mcp", "r1")
			assertGrantPage(t, read(op, versioned, 2, "", nil), "versioned", false, ConfiguredGrantPrincipal{identity.User, "versioned-caller"})
			read(op, BindingGrantSource("publication", "Same", "mcp", "r1"), 2, "", ErrStaleGrantSource)
			read(op, BindingGrantSource("missing", "Same", "mcp", ""), 2, "", ErrNotFound)
			read(op, CommandGrantSource("mcp", "r1"), 2, "", ErrNotFound)
			read(op, CommandGrantSource("command", ""), 2, "", ErrInvalid)
			read(op, legacy, 101, "", ErrInvalid)
			read(op, legacy, 1, "not+base64", ErrInvalid)
			read(caller, legacy, 1, "not+base64", ErrForbidden)
			if _, err := svc.ResolveTool(ctx, caller, "publication", "Same"); err != nil {
				t.Fatalf("the denied management caller should actually have the saved invocation grant: %v", err)
			}
			if _, err := svc.ResolveTool(ctx, op, "publication", "Same"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("management unexpectedly conferred an invocation grant: %v", err)
			}

			last := Grant{Kind: identity.Workload, SubjectID: "Ada", Permission: "legacy"}
			requireGrantOK(t, svc.SetGrant(ctx, op, last, false))
			assertGrantPage(t, read(op, legacy, 2, token, nil), "legacy", false)
			legacyEntry := grantTestMCP("")
			legacyEntry.Permission = "changed"
			requireGrantOK(t, svc.PutCapability(ctx, op, legacyEntry))
			read(op, legacy, 2, token, ErrStaleGrantPage)
			assertGrantPage(t, read(op, legacy, 0, "", nil), "changed", false, ConfiguredGrantPrincipal{identity.User, "new-grantee"})
			requireGrantOK(t, svc.PutVirtualServer(ctx, op, VirtualServer{ID: "publication", Tools: []ToolBinding{{Alias: "Same", CapabilityID: "mcp", Revision: "r1"}}}))
			read(op, legacy, 2, token, ErrStaleGrantSource)
			read(op, versioned, 2, "", ErrStaleGrantSource)
			assertGrantPage(t, read(op, BindingGrantSource("publication", "Same", "mcp", "r1"), 2, "", nil), "versioned", false, ConfiguredGrantPrincipal{identity.User, "versioned-caller"})

			for _, rev := range []string{"r1", "r2"} {
				assertGrantPage(t, read(op, CommandGrantSource("command", rev), 0, "", nil), "command-"+rev, false, ConfiguredGrantPrincipal{identity.Workload, rev})
			}
			mount := A2AGrantSource("agent", sha256.Sum256([]byte("listener-a:/Agent")))
			agentPage := read(op, mount, 1, "", nil)
			assertGrantPage(t, agentPage, "agent-permission", true, ConfiguredGrantPrincipal{identity.User, "old-agent"})
			assertGrantPage(t, read(op, mount, 1, agentPage.NextPageToken, nil), "agent-permission", false, ConfiguredGrantPrincipal{identity.Workload, "agent-worker"})
			read(op, A2AGrantSource("agent", sha256.Sum256([]byte("listener-a:/agent"))), 1, agentPage.NextPageToken, ErrInvalid)
			read(op, A2AGrantSource("agent", sha256.Sum256([]byte("listener-b:/Agent"))), 1, agentPage.NextPageToken, ErrInvalid)
			read(other, mount, 1, "", ErrNotFound)
			agent.Permission = "agent-updated"
			requireGrantOK(t, svc.PutCapability(ctx, op, agent))
			read(op, mount, 1, agentPage.NextPageToken, ErrStaleGrantPage)
			assertGrantPage(t, read(op, mount, 1, "", nil), "agent-updated", false, ConfiguredGrantPrincipal{identity.User, "new-agent"})
			requireGrantOK(t, svc.SetGrant(ctx, op, Grant{Kind: identity.User, SubjectID: "new-agent", Permission: agent.Permission}, false))
			assertGrantPage(t, read(op, mount, 1, "", nil), "agent-updated", false)
		})
	}
}

func TestConfiguredGrantIndexUpgrade(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			open := newGrantTestStore(t, backend)
			store, db := openGrantTestStore(t, open)
			op, _, _ := grantTestActors()
			svc := grantTestService(store)
			seedGrantTestPublication(t, svc, op)
			for _, grantee := range []string{"one", "two"} {
				requireGrantOK(t, svc.SetGrant(ctx, op, Grant{Kind: identity.User, SubjectID: grantee, Permission: "legacy"}, true))
			}
			seedUnrelatedGrants(t, db)
			drop := "DROP INDEX gateway_grants_permission_page"
			if backend == "mysql" {
				drop += " ON gateway_grants"
			}
			_, err := db.ExecContext(ctx, drop)
			requireGrantOK(t, err)
			found, err := inspectGrantPageIndex(ctx, db, backend)
			requireGrantOK(t, err)
			if found {
				t.Fatal("the populated prior-format fixture still has the new index")
			}
			requireGrantOK(t, db.Close())

			source := BindingGrantSource("publication", "Same", "mcp", "")
			openAndRead := func() *sql.DB {
				t.Helper()
				store, db := openGrantTestStore(t, open)
				found, err := inspectGrantPageIndex(ctx, db, backend)
				requireGrantOK(t, err)
				if !found {
					t.Fatal("store open did not adopt the populated permission index")
				}
				svc := grantTestService(store)
				first, err := svc.ReadConfiguredGrantContext(ctx, op, source, 1, "")
				requireGrantOK(t, err)
				assertGrantPage(t, first, "legacy", true, ConfiguredGrantPrincipal{identity.User, "one"})
				next, err := svc.ReadConfiguredGrantContext(ctx, op, source, 1, first.NextPageToken)
				requireGrantOK(t, err)
				assertGrantPage(t, next, "legacy", false, ConfiguredGrantPrincipal{identity.User, "two"})
				return db
			}
			db = openAndRead()
			checkGrantPageRange(t, db, backend)
			requireGrantOK(t, db.Close())
			db = openAndRead()
			_, err = db.ExecContext(ctx, drop)
			requireGrantOK(t, err)
			requireGrantOK(t, db.Close())

			start, done := make(chan struct{}), make(chan error, 2)
			for range 2 {
				go func() {
					<-start
					store, db, err := open(ctx)
					if err != nil {
						done <- err
						return
					}
					page, err := grantTestService(store).ReadConfiguredGrantContext(ctx, op, source, 1, "")
					if err == nil && (page.Permission != "legacy" || !slices.Equal(page.Principals, []ConfiguredGrantPrincipal{{identity.User, "one"}}) || page.NextPageToken == "") {
						err = fmt.Errorf("unexpected page after concurrent open: %+v", page)
					}
					done <- errors.Join(err, db.Close())
				}()
			}
			close(start)
			requireGrantOK(t, errors.Join(<-done, <-done))
			db = openAndRead()
			_, err = db.ExecContext(ctx, drop)
			requireGrantOK(t, err)
			_, err = db.ExecContext(ctx, `CREATE INDEX gateway_grants_permission_page ON gateway_grants(namespace, kind, subject, permission)`)
			requireGrantOK(t, err)
			defer func() { requireGrantOK(t, db.Close()) }()
			for range 2 {
				_, conflicting, err := open(ctx)
				if conflicting != nil {
					_ = conflicting.Close()
				}
				if !errors.Is(err, schemainit.ErrIncompatible) {
					t.Fatalf("wrong grant index was accepted or replaced: %v", err)
				}
			}
		})
	}
}

func TestConfiguredGrantIndexCatalog(t *testing.T) {
	t.Run("mysql", func(t *testing.T) {
		ctx := t.Context()
		cfg, err := mysql.ParseDSN(dbtest.DSN(t, "mysql"))
		requireGrantOK(t, err)
		if cfg.Params == nil {
			cfg.Params = make(map[string]string)
		}
		cfg.Params["group_concat_max_len"] = "1024"
		store, err := OpenServerStore(ctx, "mysql", cfg.FormatDSN())
		requireGrantOK(t, err)
		requireGrantOK(t, store.Close())

		// The DSN applies the minimum to every physical session, including
		// the connection holding Gateway's schema initialization lock.
		cfg.Params["group_concat_max_len"] = "4"
		store, err = OpenServerStore(ctx, "mysql", cfg.FormatDSN())
		requireGrantOK(t, err)
		defer func() { requireGrantOK(t, store.Close()) }()
		conn, err := store.db.Conn(ctx)
		requireGrantOK(t, err)
		defer func() { requireGrantOK(t, conn.Close()) }()
		var limit int
		requireGrantOK(t, conn.QueryRowContext(ctx, `SELECT @@session.group_concat_max_len`).Scan(&limit))
		if limit != 4 {
			t.Fatalf("minimum group_concat_max_len not active: %d", limit)
		}
		found, err := inspectGrantPageIndex(ctx, conn, "mysql")
		requireGrantOK(t, err)
		if !found {
			t.Fatal("valid grant index was not recognized with the minimum session limit")
		}

		_, err = conn.ExecContext(ctx, `DROP INDEX gateway_grants_permission_page ON gateway_grants`)
		requireGrantOK(t, err)
		_, err = conn.ExecContext(ctx, `CREATE INDEX gateway_grants_permission_page
ON gateway_grants(namespace, permission, kind, subject, (LENGTH(subject)))`)
		requireGrantOK(t, err)

		// A large aggregate limit could hide the extra key because its
		// catalog COLUMN_NAME is NULL, not because of truncation.
		cfg.Params["group_concat_max_len"] = "1024"
		conflicting, err := OpenServerStore(ctx, "mysql", cfg.FormatDSN())
		if conflicting != nil {
			_ = conflicting.Close()
		}
		if !errors.Is(err, schemainit.ErrIncompatible) {
			t.Fatalf("extra functional grant index key was accepted: %v", err)
		}
	})
}

func seedUnrelatedGrants(t *testing.T, db *sql.DB) {
	t.Helper()
	var sql strings.Builder
	sql.WriteString("INSERT INTO gateway_grants(namespace,kind,subject,permission) VALUES ")
	for i := range 2048 {
		if i != 0 {
			sql.WriteByte(',')
		}
		fmt.Fprintf(&sql, "('work','user','unrelated-%d','other-%d')", i, i)
	}
	_, err := db.ExecContext(t.Context(), sql.String())
	requireGrantOK(t, err)
}

func checkGrantPageRange(t *testing.T, db *sql.DB, backend string) {
	t.Helper()
	ctx := t.Context()
	explain, analyze := "EXPLAIN QUERY PLAN ", "ANALYZE gateway_grants"
	switch backend {
	case "mysql":
		explain, analyze = "EXPLAIN FORMAT=JSON ", "ANALYZE TABLE gateway_grants"
	case "postgres":
		explain = "EXPLAIN (FORMAT JSON) "
	}
	_, err := db.ExecContext(ctx, analyze)
	requireGrantOK(t, err)
	const explainPage = "WITH source AS (" + bindingGrantAnchor + grantPageHead + grantPageTail
	reader := registryReader{db: db, postgres: backend == "postgres"}
	rows, err := reader.query(ctx, explain+explainPage, "Same", "mcp", "", "work", "publication", 51)
	requireGrantOK(t, err)
	defer func() { _ = rows.Close() }()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if backend == "sqlite" {
			var id, parent, unused int
			requireGrantOK(t, rows.Scan(&id, &parent, &unused, &line))
		} else {
			requireGrantOK(t, rows.Scan(&line))
		}
		plan.WriteString(line)
		plan.WriteByte('\n')
	}
	requireGrantOK(t, rows.Err())
	content := plan.String()
	if !grantPageUsesRange(t, content, backend) {
		t.Fatalf("sparse permission does not use the permission-leading lookup:\n%s", content)
	}
}

func grantPageUsesRange(t *testing.T, plan, backend string) bool {
	t.Helper()
	const index = "gateway_grants_permission_page"
	if backend == "sqlite" {
		return strings.Contains(plan, index+" (namespace=? AND permission=?)")
	}
	var tree any
	requireGrantOK(t, json.Unmarshal([]byte(plan), &tree))
	var search func(any) bool
	search = func(node any) bool {
		switch node := node.(type) {
		case map[string]any:
			if backend == "mysql" && node["key"] == index {
				keys, _ := node["used_key_parts"].([]any)
				return len(keys) >= 2 && keys[0] == "namespace" && keys[1] == "permission"
			}
			if backend == "postgres" && node["Index Name"] == index {
				cond, _ := node["Index Cond"].(string)
				return strings.Contains(cond, "namespace") && strings.Contains(cond, "permission")
			}
			for _, child := range node {
				if search(child) {
					return true
				}
			}
		case []any:
			for _, child := range node {
				if search(child) {
					return true
				}
			}
		}
		return false
	}
	return search(tree)
}

const grantTestSchema = `{"type":"object"}`

type grantTestOpen func(context.Context) (Store, *sql.DB, error)

func newGrantTestStore(t *testing.T, backend string) grantTestOpen {
	t.Helper()
	if backend == "sqlite" {
		path := filepath.Join(t.TempDir(), "gateway.sqlite")
		return func(ctx context.Context) (Store, *sql.DB, error) {
			store, err := OpenSQLite(ctx, path)
			if err != nil {
				return nil, nil, err
			}
			return store, store.db, nil
		}
	}
	dsn := dbtest.DSN(t, backend)
	return func(ctx context.Context) (Store, *sql.DB, error) {
		store, err := OpenServerStore(ctx, backend, dsn)
		if err != nil {
			return nil, nil, err
		}
		return store, store.db, nil
	}
}

func openGrantTestStore(t *testing.T, open grantTestOpen) (Store, *sql.DB) {
	t.Helper()
	store, db, err := open(t.Context())
	requireGrantOK(t, err)
	return store, db
}

func grantTestActors() (op, other, caller identity.Actor) {
	user := func(namespace, subject string) identity.Actor {
		return identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: subject}}
	}
	return user("work", "operator"), user("other", "operator"), user("work", "consumer")
}

func grantTestService(store Store) *Service {
	op, other, _ := grantTestActors()
	return NewService(store, func(_ context.Context, actor identity.Actor) bool { return actor == op || actor == other })
}

func grantTestMCP(revision string) Capability {
	c := Capability{ID: "mcp", Revision: revision, Protocol: MCP, UpstreamID: "tools", UpstreamTool: "echo", Permission: "legacy"}
	if revision != "" {
		c.Permission, c.InputSchema, c.OutputSchema = "versioned", grantTestSchema, grantTestSchema
	}
	return c
}

func seedGrantTestPublication(t *testing.T, svc *Service, actor identity.Actor) {
	t.Helper()
	ctx := t.Context()
	requireGrantOK(t, svc.PutUpstream(ctx, actor, Upstream{ID: "tools", Protocol: MCP, Endpoint: "https://example.test/mcp"}))
	requireGrantOK(t, svc.PutCapability(ctx, actor, grantTestMCP("")))
	requireGrantOK(t, svc.PutCapability(ctx, actor, grantTestMCP("r1")))
	binding := ToolBinding{Alias: "Same", CapabilityID: "mcp"}
	requireGrantOK(t, svc.PutVirtualServer(ctx, actor, VirtualServer{ID: "publication", Tools: []ToolBinding{binding, {Alias: "same", CapabilityID: "mcp", Revision: "r1"}}}))
	requireGrantOK(t, svc.PutVirtualServer(ctx, actor, VirtualServer{ID: "other-publication", Tools: []ToolBinding{binding}}))
}

func assertGrantPage(t *testing.T, page ConfiguredGrantPage, permission string, more bool, principals ...ConfiguredGrantPrincipal) {
	t.Helper()
	if page.Permission != permission || (page.NextPageToken != "") != more || !slices.Equal(page.Principals, principals) {
		t.Fatalf("grant page: got %+v; want permission %q, principals %+v, more=%t", page, permission, principals, more)
	}
}

func requireGrantOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
