package httptransport

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
)

func (a GatewayAccess) inventory(path string, svc *gateway.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.EscapedPath() != path {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(query["namespace"]) != 1 || len(query["view"]) != 1 {
			http.Error(w, "expected one namespace and view", http.StatusBadRequest)
			return
		}
		ctx, actor, ok := a.inventoryScope(w, r, query.Get("namespace"))
		if !ok {
			return
		}
		view := query.Get("view")
		if view == "tools" && (len(query) != 3 || len(query["server"]) != 1) || view != "tools" && len(query) != 2 {
			http.Error(w, "invalid inventory query", http.StatusBadRequest)
			return
		}
		switch view {
		case "upstreams":
			upstreams, err := svc.ListUpstreams(ctx, actor)
			type row struct {
				ID       string           `json:"id"`
				Protocol gateway.Protocol `json:"protocol"`
			}
			items := make([]row, len(upstreams))
			for i, upstream := range upstreams {
				items[i] = row{upstream.ID, upstream.Protocol}
			}
			writeInventory(w, items, err)
		case "servers":
			servers, err := svc.ListManagedVirtualServers(ctx, actor)
			type row struct {
				ID string `json:"id"`
			}
			items := make([]row, len(servers))
			for i, id := range servers {
				items[i] = row{id}
			}
			writeInventory(w, items, err)
		case "tools":
			publication, err := svc.GetManagedVirtualServer(ctx, actor, query.Get("server"))
			type row struct {
				Alias      string `json:"alias"`
				Capability string `json:"capability_id"`
				Revision   string `json:"revision"`
			}
			items := make([]row, len(publication.Server.Tools))
			for i, tool := range publication.Server.Tools {
				items[i] = row{tool.Alias, tool.CapabilityID, tool.Revision}
			}
			writeInventory(w, items, err)
		default:
			http.Error(w, "unknown inventory view", http.StatusBadRequest)
		}
	})
}

func (a GatewayAccess) inventoryScope(w http.ResponseWriter, r *http.Request, namespace string) (context.Context, identity.Actor, bool) {
	headers := r.Header.Values("Authorization")
	if a.Inventory != nil && len(headers) == 1 {
		bearer, err := auth.ParseBearer(headers[0])
		if err == nil && strings.Contains(bearer, ".") {
			ctx, ok := admitToken(w, r, namespace, bearer, nil, a.Inventory)
			if !ok {
				return nil, identity.Actor{}, false
			}
			actor, _ := rpcauth.Actor(ctx)
			return ctx, actor, true
		}
	}
	return a.operatorScope(w, r, namespace)
}

func writeInventory(w http.ResponseWriter, items any, err error) {
	switch {
	case err == nil:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Items any `json:"items"`
		}{items})
	case errors.Is(err, gateway.ErrInvalid):
		http.Error(w, "invalid inventory query", http.StatusBadRequest)
	case errors.Is(err, gateway.ErrForbidden):
		http.Error(w, "operator access denied", http.StatusForbidden)
	case errors.Is(err, gateway.ErrNotFound):
		http.Error(w, "inventory item not found", http.StatusNotFound)
	default:
		http.Error(w, "inventory unavailable", http.StatusServiceUnavailable)
	}
}
