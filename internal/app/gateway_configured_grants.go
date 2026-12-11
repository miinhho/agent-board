package app

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (r *gatewayRPC) ReadConfiguredGrantContext(ctx context.Context, req *gatewayv1.ReadConfiguredGrantContextRequest) (*gatewayv1.ReadConfiguredGrantContextResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	source := req.GetSource()
	var selection gateway.ConfiguredGrantSource
	if binding := source.GetBinding(); binding != nil && binding.PublicRevision != nil {
		selection = gateway.BindingGrantSource(binding.GetPublicationId(), binding.GetAlias(), binding.GetCapabilityId(), binding.GetPublicRevision())
	} else if command := source.GetCommand(); command != nil && command.PublicRevision != nil {
		selection = gateway.CommandGrantSource(command.GetCapabilityId(), command.GetPublicRevision())
	}
	page, err := r.svc.ReadConfiguredGrantContext(ctx, actor, selection, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, configuredGrantRPCError(err)
	}
	confirmed := &gatewayv1.ConfiguredGrantSource{}
	if binding := source.GetBinding(); binding != nil {
		confirmed.Selector = &gatewayv1.ConfiguredGrantSource_Binding{Binding: &gatewayv1.ConfiguredGrantBinding{
			PublicationId: binding.GetPublicationId(), Alias: binding.GetAlias(), CapabilityId: binding.GetCapabilityId(), PublicRevision: binding.PublicRevision,
		}}
	} else {
		command := source.GetCommand()
		confirmed.Selector = &gatewayv1.ConfiguredGrantSource_Command{Command: &gatewayv1.ConfiguredGrantCommand{
			CapabilityId: command.GetCapabilityId(), PublicRevision: command.PublicRevision,
		}}
	}
	principals := make([]*gatewayv1.ConfiguredGrantPrincipal, len(page.Principals))
	for i, principal := range page.Principals {
		principals[i] = &gatewayv1.ConfiguredGrantPrincipal{PrincipalKind: string(principal.Kind), SubjectId: principal.SubjectID}
	}
	return &gatewayv1.ReadConfiguredGrantContextResponse{
		Source: confirmed, Permission: page.Permission, Principals: principals, NextPageToken: page.NextPageToken,
	}, nil
}

func configuredGrantRPCError(err error) error {
	switch {
	case errors.Is(err, gateway.ErrStaleGrantSource):
		return status.Error(codes.FailedPrecondition, "configured grant source changed")
	case errors.Is(err, gateway.ErrStaleGrantPage):
		return status.Error(codes.Aborted, "configured grant page changed")
	default:
		mapped := gatewayError(err)
		if status.Code(mapped) == codes.Internal {
			return status.Error(codes.Unavailable, "configured grant context unavailable")
		}
		return mapped
	}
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

func a2aConfiguredGrantContext(ctx context.Context, w http.ResponseWriter, svc *gateway.Service, listener *a2ahttp.Verification, actor identity.Actor, query url.Values) {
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
	source, err := listener.ConfiguredGrantSource(actor.Namespace, path, capability)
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
