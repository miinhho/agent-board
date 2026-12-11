package a2ahttp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

// IndexHandler resolves requests against this listener's mounts after namespace admission.
func (v *Verification) IndexHandler(indexPath string, service *gateway.Service, admit func(http.ResponseWriter, *http.Request, string) (context.Context, identity.Actor, bool)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.EscapedPath() != indexPath {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		namespaces := query["namespace"]
		if err != nil || len(namespaces) != 1 {
			http.Error(w, "expected one namespace", http.StatusBadRequest)
			return
		}
		ctx, actor, ok := admit(w, r, namespaces[0])
		if !ok {
			return
		}
		if query.Has("mode") || query.Has("path") || query.Has("capability") ||
			query.Has("pageSize") || query.Has("pageToken") {
			v.serveConfiguredGrants(ctx, w, service, actor, query)
			return
		}
		rows, err := v.Index(ctx, service, actor)
		if errors.Is(err, gateway.ErrForbidden) {
			http.Error(w, "operator access denied", http.StatusForbidden)
			return
		}
		if err != nil {
			http.Error(w, "route inspection unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Routes []OperatorRoute `json:"routes"`
		}{rows})
	})
}
