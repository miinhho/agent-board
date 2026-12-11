package agentboard

import (
	"context"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Workspaces manages server-owned Workspace resources and runs commands in them.
type Workspaces struct{ role role }

type Workspace struct {
	ID, Image, State string
	ExpiresAt        time.Time
}

// WorkspaceSummary describes a recorded binding, not live provider state.
type WorkspaceSummary struct {
	ID, Image         string
	RecordedExpiresAt time.Time
}

type WorkspaceBinding struct {
	WorkspaceSummary
	// DeletionRecorded does not establish provider absence or process exit.
	DeletionRecorded bool
}

type WorkspaceInspectOptions struct {
	ObserveProvider bool
}

type WorkspaceInspection struct {
	Workspace WorkspaceBinding
	// BindingReadAt is independent of any later provider observation.
	BindingReadAt       time.Time
	ProviderObservation WorkspaceProviderObservation
}

type WorkspaceProviderObservationStatus string

const (
	WorkspaceProviderNotQueried  WorkspaceProviderObservationStatus = "not_queried"
	WorkspaceProviderPresent     WorkspaceProviderObservationStatus = "present"
	WorkspaceProviderAbsent      WorkspaceProviderObservationStatus = "absent"
	WorkspaceProviderUnavailable WorkspaceProviderObservationStatus = "unavailable"
	WorkspaceProviderUnknown     WorkspaceProviderObservationStatus = "unknown"
)

type WorkspaceProviderObservation struct {
	Status            WorkspaceProviderObservationStatus
	CheckedAt         time.Time
	ProviderState     string
	ProviderExpiresAt time.Time
}

type WorkspaceListOptions struct {
	AfterWorkspaceID string
	PageSize         int32
}

type WorkspacePage struct {
	Workspaces           []WorkspaceSummary
	NextAfterWorkspaceID string
}

type WorkspaceOptions struct {
	Image string
	TTL   time.Duration
}

func (w *Workspaces) Create(ctx context.Context, operationID string, options WorkspaceOptions) (*Workspace, error) {
	res, err := unary(ctx, w.role, wire.NewWorkspaceServiceClient, wire.WorkspaceServiceClient.CreateWorkspace, &wire.CreateWorkspaceRequest{
		Namespace:   w.role.namespace,
		OperationId: operationID, Image: options.Image, Ttl: duration(options.TTL),
	})
	if err != nil {
		return nil, err
	}
	return workspaceValue(res.GetWorkspace())
}

func (w *Workspaces) Get(ctx context.Context, id string) (*Workspace, error) {
	res, err := unary(ctx, w.role, wire.NewWorkspaceServiceClient, wire.WorkspaceServiceClient.GetWorkspace, &wire.GetWorkspaceRequest{Namespace: w.role.namespace, WorkspaceId: id})
	if err != nil {
		return nil, err
	}
	return workspaceValue(res.GetWorkspace())
}

// Inspect reads an exact recorded binding, including expired and deleted
// bindings. By default it does not query the provider.
func (w *Workspaces) Inspect(ctx context.Context, id string, options WorkspaceInspectOptions) (*WorkspaceInspection, error) {
	res, err := unary(ctx, w.role, wire.NewWorkspaceServiceClient, wire.WorkspaceServiceClient.InspectWorkspace, &wire.InspectWorkspaceRequest{
		Namespace: w.role.namespace, WorkspaceId: id, ObserveProvider: options.ObserveProvider,
	})
	if err != nil {
		return nil, err
	}
	space := res.GetWorkspace()
	if space.GetId() == "" {
		return nil, status.Error(codes.Internal, "InspectWorkspace response omitted its resource ID")
	}
	return &WorkspaceInspection{
		Workspace: WorkspaceBinding{
			WorkspaceSummary: WorkspaceSummary{
				ID:                space.GetId(),
				Image:             space.GetImage(),
				RecordedExpiresAt: timestamp(space.GetRecordedExpiresAt()),
			},
			DeletionRecorded: space.GetDeletionRecorded(),
		},
		BindingReadAt:       timestamp(res.GetBindingReadAt()),
		ProviderObservation: workspaceObservationValue(res.GetProviderObservation()),
	}, nil
}

func workspaceObservationValue(value *wire.WorkspaceProviderObservation) WorkspaceProviderObservation {
	result := WorkspaceProviderObservation{Status: WorkspaceProviderUnknown}
	if value == nil {
		return result
	}
	switch value.GetStatus() {
	case wire.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_NOT_QUERIED:
		result.Status = WorkspaceProviderNotQueried
	case wire.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_PRESENT:
		result.Status = WorkspaceProviderPresent
	case wire.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_ABSENT:
		result.Status = WorkspaceProviderAbsent
	case wire.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_UNAVAILABLE:
		result.Status = WorkspaceProviderUnavailable
	}
	result.CheckedAt = timestamp(value.GetCheckedAt())
	result.ProviderState = value.GetProviderState()
	result.ProviderExpiresAt = timestamp(value.GetProviderExpiresAt())
	return result
}

// List fetches a page of recorded Workspace bindings in the configured namespace.
func (w *Workspaces) List(ctx context.Context, options WorkspaceListOptions) (WorkspacePage, error) {
	res, err := unary(ctx, w.role, wire.NewWorkspaceServiceClient, wire.WorkspaceServiceClient.ListWorkspaces, &wire.ListWorkspacesRequest{
		Namespace: w.role.namespace, AfterWorkspaceId: options.AfterWorkspaceID, PageSize: options.PageSize,
	})
	if err != nil {
		return WorkspacePage{}, err
	}
	spaces := make([]WorkspaceSummary, len(res.GetWorkspaces()))
	for i, space := range res.GetWorkspaces() {
		spaces[i] = workspaceSummaryValue(space)
	}
	return WorkspacePage{Workspaces: spaces, NextAfterWorkspaceID: res.GetNextAfterWorkspaceId()}, nil
}

func workspaceSummaryValue(space *wire.WorkspaceSummary) WorkspaceSummary {
	return WorkspaceSummary{ID: space.GetId(), Image: space.GetImage(), RecordedExpiresAt: timestamp(space.GetRecordedExpiresAt())}
}

func (w *Workspaces) Run(ctx context.Context, id string, argv []string, env map[string]string) (int32, error) {
	res, err := unary(ctx, w.role, wire.NewWorkspaceServiceClient, wire.WorkspaceServiceClient.RunCommand, &wire.RunCommandRequest{Namespace: w.role.namespace, WorkspaceId: id, Argv: argv, Env: env})
	return res.GetExitCode(), err
}

// Delete requests deletion; its receipt is not proof that a process exited.
func (w *Workspaces) Delete(ctx context.Context, id string) error {
	_, err := unary(ctx, w.role, wire.NewWorkspaceServiceClient, wire.WorkspaceServiceClient.DeleteWorkspace, &wire.DeleteWorkspaceRequest{Namespace: w.role.namespace, WorkspaceId: id})
	return err
}

func workspaceValue(w *wire.Workspace) (*Workspace, error) {
	if w.GetId() == "" {
		return nil, status.Error(codes.Internal, "Workspace response omitted its resource ID")
	}
	return &Workspace{ID: w.GetId(), Image: w.GetImage(), State: w.GetState(), ExpiresAt: timestamp(w.GetExpiresAt())}, nil
}
