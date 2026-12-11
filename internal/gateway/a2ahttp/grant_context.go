package a2ahttp

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

// The cursor is bound to the admitted mount on this listener, not only to its capability.
func (v *Verification) configuredGrantSource(namespace, path, expectedCapability string) (gateway.ConfiguredGrantSource, error) {
	mount, ok := v.mounts[path]
	if !ok || mount.Namespace != namespace {
		return gateway.ConfiguredGrantSource{}, gateway.ErrNotFound
	}
	if mount.CapabilityID != expectedCapability {
		return gateway.ConfiguredGrantSource{}, gateway.ErrStaleGrantSource
	}
	fields, _ := json.Marshal([4]string{"gateway-configured-grants/a2a/v1", namespace, path, mount.CapabilityID})
	hash := hmac.New(sha256.New, v.grantCursorKey[:])
	hash.Write(fields)
	var scope [sha256.Size]byte
	hash.Sum(scope[:0])
	return gateway.A2AGrantSource(mount.CapabilityID, scope), nil
}

type configuredGrantHTTPPrincipal struct {
	Kind      identity.Kind `json:"principalKind"`
	SubjectID string        `json:"subjectId"`
}

type a2aConfiguredGrantPage struct {
	Path          string                         `json:"path"`
	CapabilityID  string                         `json:"capabilityId"`
	Permission    string                         `json:"permission"`
	Principals    []configuredGrantHTTPPrincipal `json:"principals"`
	NextPageToken string                         `json:"nextPageToken"`
}

func (v *Verification) serveConfiguredGrants(ctx context.Context, w http.ResponseWriter, svc *gateway.Service, actor identity.Actor, query url.Values) {
	if err := svc.CheckA2AOperator(ctx, actor); err != nil {
		writeA2AConfiguredGrantError(w, http.StatusForbidden, "denied")
		return
	}
	path, capability := query.Get("path"), query.Get("capability")
	if len(query["mode"]) != 1 || query.Get("mode") != "configured-grants" ||
		len(query["path"]) != 1 || path == "" || len(query["capability"]) != 1 || gateway.ValidateID(capability) != nil ||
		len(query["pageSize"]) > 1 || len(query["pageToken"]) > 1 {
		writeA2AConfiguredGrantError(w, http.StatusBadRequest, "invalid")
		return
	}
	var pageSize int
	if query.Has("pageSize") {
		size, err := strconv.ParseUint(query.Get("pageSize"), 10, 32)
		if err != nil || size > 100 {
			writeA2AConfiguredGrantError(w, http.StatusBadRequest, "invalid")
			return
		}
		pageSize = int(size)
	}
	source, err := v.configuredGrantSource(actor.Namespace, path, capability)
	if err != nil {
		if errors.Is(err, gateway.ErrStaleGrantSource) {
			writeA2AConfiguredGrantError(w, http.StatusConflict, "sourceChanged")
		} else {
			writeA2AConfiguredGrantError(w, http.StatusNotFound, "unmapped")
		}
		return
	}
	page, err := svc.ReadConfiguredGrantContext(ctx, actor, source, pageSize, query.Get("pageToken"))
	if err != nil {
		switch {
		case errors.Is(err, gateway.ErrInvalid):
			writeA2AConfiguredGrantError(w, http.StatusBadRequest, "invalid")
		case errors.Is(err, gateway.ErrNotFound):
			writeA2AConfiguredGrantError(w, http.StatusNotFound, "unresolved")
		case errors.Is(err, gateway.ErrStaleGrantPage):
			writeA2AConfiguredGrantError(w, http.StatusConflict, "pageChanged")
		case errors.Is(err, gateway.ErrForbidden):
			writeA2AConfiguredGrantError(w, http.StatusForbidden, "denied")
		default:
			writeA2AConfiguredGrantError(w, http.StatusServiceUnavailable, "unavailable")
		}
		return
	}
	principals := make([]configuredGrantHTTPPrincipal, len(page.Principals))
	for i, principal := range page.Principals {
		principals[i] = configuredGrantHTTPPrincipal{Kind: principal.Kind, SubjectID: principal.SubjectID}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(a2aConfiguredGrantPage{
		Path: path, CapabilityID: capability, Permission: page.Permission, Principals: principals, NextPageToken: page.NextPageToken,
	})
}

func writeA2AConfiguredGrantError(w http.ResponseWriter, code int, reason string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(struct {
		Reason string `json:"reason"`
	}{reason})
}
