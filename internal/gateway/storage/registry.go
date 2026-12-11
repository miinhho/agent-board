package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/sqlitegen"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func command(id, revision string) *gateway.CommandTarget {
	if id == "" {
		return nil
	}
	return &gateway.CommandTarget{ID: id, Revision: revision}
}

func convertRows[From, To any](rows []From, convert func(From) To) []To {
	if len(rows) == 0 {
		return nil
	}
	out := make([]To, len(rows))
	for i, row := range rows {
		out[i] = convert(row)
	}
	return out
}

func mapListUpstreams(row sqlitegen.ListUpstreamsRow) gateway.Upstream {
	return gateway.Upstream{ID: row.ID, Protocol: gateway.Protocol(row.Protocol), Endpoint: row.Endpoint}
}

func (s registryReader) ListUpstreams(ctx context.Context, namespace string) ([]gateway.Upstream, error) {
	switch s.driver {
	case "sqlite":
		rows, err := sqlitegen.New(s.db).ListUpstreams(ctx, namespace)
		return convertRows(rows, mapListUpstreams), err
	case "mysql":
		rows, err := mysqlgen.New(s.db).ListUpstreams(ctx, namespace)
		return convertRows(rows, func(row mysqlgen.ListUpstreamsRow) gateway.Upstream {
			return mapListUpstreams(sqlitegen.ListUpstreamsRow(row))
		}), err
	default:
		rows, err := postgresgen.New(s.db).ListUpstreams(ctx, namespace)
		return convertRows(rows, func(row postgresgen.ListUpstreamsRow) gateway.Upstream {
			return mapListUpstreams(sqlitegen.ListUpstreamsRow(row))
		}), err
	}
}

func mapListCapabilities(row sqlitegen.ListCapabilitiesRow) gateway.Capability {
	return gateway.Capability{ID: row.ID, UpstreamID: row.UpstreamID, Protocol: gateway.Protocol(row.Protocol), UpstreamTool: row.UpstreamTool, Permission: row.Permission, Description: row.Description, Command: command(row.CommandID, row.CommandRevision), Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema}
}

func (s registryReader) ListCapabilities(ctx context.Context, p identity.Actor) ([]gateway.Capability, error) {
	switch s.driver {
	case "sqlite":
		rows, err := sqlitegen.New(s.db).ListCapabilities(ctx, sqlitegen.ListCapabilitiesParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID})
		return convertRows(rows, mapListCapabilities), err
	case "mysql":
		rows, err := mysqlgen.New(s.db).ListCapabilities(ctx, mysqlgen.ListCapabilitiesParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID})
		return convertRows(rows, func(row mysqlgen.ListCapabilitiesRow) gateway.Capability {
			return mapListCapabilities(sqlitegen.ListCapabilitiesRow(row))
		}), err
	default:
		rows, err := postgresgen.New(s.db).ListCapabilities(ctx, postgresgen.ListCapabilitiesParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID})
		return convertRows(rows, func(row postgresgen.ListCapabilitiesRow) gateway.Capability {
			return gateway.Capability{ID: row.ID, UpstreamID: row.UpstreamID, Protocol: gateway.Protocol(row.Protocol), UpstreamTool: row.UpstreamTool, Permission: row.Permission, Description: string(row.Description), Command: command(row.CommandID, row.CommandRevision), Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema}
		}), err
	}
}

func (s registryReader) ListVirtualServers(ctx context.Context, p identity.Actor) ([]string, error) {
	switch s.driver {
	case "sqlite":
		return sqlitegen.New(s.db).ListVirtualServers(ctx, sqlitegen.ListVirtualServersParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID})
	case "mysql":
		return mysqlgen.New(s.db).ListVirtualServers(ctx, mysqlgen.ListVirtualServersParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID})
	default:
		return postgresgen.New(s.db).ListVirtualServers(ctx, postgresgen.ListVirtualServersParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID})
	}
}

func (s registryReader) ListManagedVirtualServers(ctx context.Context, namespace string) ([]string, error) {
	switch s.driver {
	case "sqlite":
		return sqlitegen.New(s.db).ListManagedVirtualServers(ctx, namespace)
	case "mysql":
		return mysqlgen.New(s.db).ListManagedVirtualServers(ctx, namespace)
	default:
		return postgresgen.New(s.db).ListManagedVirtualServers(ctx, namespace)
	}
}

func mapListGrants(row sqlitegen.ListGrantsRow) gateway.Grant {
	return gateway.Grant{Kind: identity.Kind(row.Kind), SubjectID: row.Subject, Permission: row.Permission}
}

func (s registryReader) ListGrants(ctx context.Context, namespace string) ([]gateway.Grant, error) {
	switch s.driver {
	case "sqlite":
		rows, err := sqlitegen.New(s.db).ListGrants(ctx, namespace)
		return convertRows(rows, mapListGrants), err
	case "mysql":
		rows, err := mysqlgen.New(s.db).ListGrants(ctx, namespace)
		return convertRows(rows, func(row mysqlgen.ListGrantsRow) gateway.Grant { return mapListGrants(sqlitegen.ListGrantsRow(row)) }), err
	default:
		rows, err := postgresgen.New(s.db).ListGrants(ctx, namespace)
		return convertRows(rows, func(row postgresgen.ListGrantsRow) gateway.Grant { return mapListGrants(sqlitegen.ListGrantsRow(row)) }), err
	}
}

func mapListManagedMcpTargets(row sqlitegen.ListManagedMcpTargetsRow) gateway.ManagedMcpTarget {
	return gateway.ManagedMcpTarget{CapabilityID: row.ID, Revision: row.PublicRevision, UpstreamID: row.UpstreamID, UpstreamTool: row.UpstreamTool, Command: command(row.CommandID, row.CommandRevision)}
}

func (s registryReader) ListManagedMcpTargets(ctx context.Context, namespace string) ([]gateway.ManagedMcpTarget, error) {
	switch s.driver {
	case "sqlite":
		rows, err := sqlitegen.New(s.db).ListManagedMcpTargets(ctx, namespace)
		return convertRows(rows, mapListManagedMcpTargets), err
	case "mysql":
		rows, err := mysqlgen.New(s.db).ListManagedMcpTargets(ctx, namespace)
		return convertRows(rows, func(row mysqlgen.ListManagedMcpTargetsRow) gateway.ManagedMcpTarget {
			return mapListManagedMcpTargets(sqlitegen.ListManagedMcpTargetsRow(row))
		}), err
	default:
		rows, err := postgresgen.New(s.db).ListManagedMcpTargets(ctx, namespace)
		return convertRows(rows, func(row postgresgen.ListManagedMcpTargetsRow) gateway.ManagedMcpTarget {
			return mapListManagedMcpTargets(sqlitegen.ListManagedMcpTargetsRow(row))
		}), err
	}
}

func mapListTools(row sqlitegen.ListToolsRow) gateway.ToolRoute {
	return gateway.ToolRoute{Alias: row.Alias, CapabilityID: row.CapabilityID, Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema, Description: row.Description, UpstreamTool: row.UpstreamTool, Endpoint: row.Endpoint, Command: command(row.CommandID, row.CommandRevision)}
}

func (s registryReader) ListTools(ctx context.Context, p identity.Actor, serverID string) ([]gateway.ToolRoute, error) {
	switch s.driver {
	case "sqlite":
		rows, err := sqlitegen.New(s.db).ListTools(ctx, sqlitegen.ListToolsParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, ServerID: serverID})
		return convertRows(rows, mapListTools), err
	case "mysql":
		rows, err := mysqlgen.New(s.db).ListTools(ctx, mysqlgen.ListToolsParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, ServerID: serverID})
		return convertRows(rows, func(row mysqlgen.ListToolsRow) gateway.ToolRoute { return mapListTools(sqlitegen.ListToolsRow(row)) }), err
	default:
		rows, err := postgresgen.New(s.db).ListTools(ctx, postgresgen.ListToolsParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, ServerID: serverID})
		return convertRows(rows, func(row postgresgen.ListToolsRow) gateway.ToolRoute {
			return gateway.ToolRoute{Alias: row.Alias, CapabilityID: row.CapabilityID, Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema, Description: string(row.Description), UpstreamTool: row.UpstreamTool, Endpoint: row.Endpoint, Command: command(row.CommandID, row.CommandRevision)}
		}), err
	}
}

func (s registryReader) ResolveTool(ctx context.Context, p identity.Actor, serverID, alias string) (gateway.ToolRoute, error) {
	switch s.driver {
	case "sqlite":
		row, err := sqlitegen.New(s.db).ResolveTool(ctx, sqlitegen.ResolveToolParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, ServerID: serverID, Alias: alias})
		return gateway.ToolRoute{Alias: row.Alias, CapabilityID: row.CapabilityID, Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema, Description: row.Description, UpstreamTool: row.UpstreamTool, Endpoint: row.Endpoint, Command: command(row.CommandID, row.CommandRevision)}, classifyLookup(err)
	case "mysql":
		row, err := mysqlgen.New(s.db).ResolveTool(ctx, mysqlgen.ResolveToolParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, ServerID: serverID, Alias: alias})
		return gateway.ToolRoute{Alias: row.Alias, CapabilityID: row.CapabilityID, Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema, Description: row.Description, UpstreamTool: row.UpstreamTool, Endpoint: row.Endpoint, Command: command(row.CommandID, row.CommandRevision)}, classifyLookup(err)
	default:
		row, err := postgresgen.New(s.db).ResolveTool(ctx, postgresgen.ResolveToolParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, ServerID: serverID, Alias: alias})
		return gateway.ToolRoute{Alias: row.Alias, CapabilityID: row.CapabilityID, Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema, Description: string(row.Description), UpstreamTool: row.UpstreamTool, Endpoint: row.Endpoint, Command: command(row.CommandID, row.CommandRevision)}, classifyLookup(err)
	}
}

func (s registryReader) ResolveRevision(ctx context.Context, p identity.Actor, id, revision string) (gateway.ToolRoute, error) {
	switch s.driver {
	case "sqlite":
		row, err := sqlitegen.New(s.db).ResolveRevision(ctx, sqlitegen.ResolveRevisionParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, ID: id, PublicRevision: revision})
		return gateway.ToolRoute{CapabilityID: row.CapabilityID, Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema, Description: row.Description, UpstreamTool: row.UpstreamTool, Endpoint: row.Endpoint, Command: command(row.CommandID, row.CommandRevision)}, classifyLookup(err)
	case "mysql":
		row, err := mysqlgen.New(s.db).ResolveRevision(ctx, mysqlgen.ResolveRevisionParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, ID: id, PublicRevision: revision})
		return gateway.ToolRoute{CapabilityID: row.CapabilityID, Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema, Description: row.Description, UpstreamTool: row.UpstreamTool, Endpoint: row.Endpoint, Command: command(row.CommandID, row.CommandRevision)}, classifyLookup(err)
	default:
		row, err := postgresgen.New(s.db).ResolveRevision(ctx, postgresgen.ResolveRevisionParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, ID: id, PublicRevision: revision})
		return gateway.ToolRoute{CapabilityID: row.CapabilityID, Revision: row.PublicRevision, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema, Description: string(row.Description), UpstreamTool: row.UpstreamTool, Endpoint: row.Endpoint, Command: command(row.CommandID, row.CommandRevision)}, classifyLookup(err)
	}
}

func (s registryReader) GetManagedCommandTarget(ctx context.Context, namespace, id, revision string) (gateway.CommandTarget, error) {
	return getManagedCommandTarget(ctx, s.db, s.driver, namespace, id, revision)
}

func allowCommandPublication(ctx context.Context, tx *sql.Tx, driver, namespace string, b gateway.ToolBinding, unrestricted bool, approve gateway.CommandApproval) (bool, error) {
	if unrestricted || approve == nil || b.Revision == "" {
		return unrestricted, nil
	}
	target, err := getManagedCommandTarget(ctx, tx, driver, namespace, b.CapabilityID, b.Revision)
	if errors.Is(err, gateway.ErrNotFound) {
		// The insert may still bind an upstream revision, but not a command.
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return approve(namespace, gateway.CommandBinding{CapabilityID: b.CapabilityID, CapabilityRevision: b.Revision, Target: target}), nil
}

func getManagedCommandTarget(ctx context.Context, db sqlitegen.DBTX, driver, namespace, id, revision string) (gateway.CommandTarget, error) {
	switch driver {
	case "sqlite":
		row, err := sqlitegen.New(db).GetManagedCommandTarget(ctx, sqlitegen.GetManagedCommandTargetParams{Namespace: namespace, ID: id, PublicRevision: revision})
		return gateway.CommandTarget{ID: row.CommandID, Revision: row.CommandRevision}, classifyLookup(err)
	case "mysql":
		row, err := mysqlgen.New(db).GetManagedCommandTarget(ctx, mysqlgen.GetManagedCommandTargetParams{Namespace: namespace, ID: id, PublicRevision: revision})
		return gateway.CommandTarget{ID: row.CommandID, Revision: row.CommandRevision}, classifyLookup(err)
	default:
		row, err := postgresgen.New(db).GetManagedCommandTarget(ctx, postgresgen.GetManagedCommandTargetParams{Namespace: namespace, ID: id, PublicRevision: revision})
		return gateway.CommandTarget{ID: row.CommandID, Revision: row.CommandRevision}, classifyLookup(err)
	}
}

func (s registryReader) ResolveA2A(ctx context.Context, p identity.Actor, id string) (gateway.A2ATarget, error) {
	switch s.driver {
	case "sqlite":
		row, err := sqlitegen.New(s.db).ResolveA2A(ctx, sqlitegen.ResolveA2AParams{Namespace: p.Namespace, CapabilityID: id, Kind: string(p.Kind), Subject: p.SubjectID})
		return gateway.A2ATarget{UpstreamID: row.UpstreamID, Endpoint: row.Endpoint}, classifyLookup(err)
	case "mysql":
		row, err := mysqlgen.New(s.db).ResolveA2A(ctx, mysqlgen.ResolveA2AParams{Namespace: p.Namespace, CapabilityID: id, Kind: string(p.Kind), Subject: p.SubjectID})
		return gateway.A2ATarget{UpstreamID: row.UpstreamID, Endpoint: row.Endpoint}, classifyLookup(err)
	default:
		row, err := postgresgen.New(s.db).ResolveA2A(ctx, postgresgen.ResolveA2AParams{Namespace: p.Namespace, CapabilityID: id, Kind: string(p.Kind), Subject: p.SubjectID})
		return gateway.A2ATarget{UpstreamID: row.UpstreamID, Endpoint: row.Endpoint}, classifyLookup(err)
	}
}

func (s registryReader) InspectA2A(ctx context.Context, namespace, id string) (gateway.A2ATarget, error) {
	switch s.driver {
	case "sqlite":
		row, err := sqlitegen.New(s.db).InspectA2A(ctx, sqlitegen.InspectA2AParams{Namespace: namespace, ID: id})
		return gateway.A2ATarget{UpstreamID: row.UpstreamID, Endpoint: row.Endpoint}, classifyLookup(err)
	case "mysql":
		row, err := mysqlgen.New(s.db).InspectA2A(ctx, mysqlgen.InspectA2AParams{Namespace: namespace, ID: id})
		return gateway.A2ATarget{UpstreamID: row.UpstreamID, Endpoint: row.Endpoint}, classifyLookup(err)
	default:
		row, err := postgresgen.New(s.db).InspectA2A(ctx, postgresgen.InspectA2AParams{Namespace: namespace, ID: id})
		return gateway.A2ATarget{UpstreamID: row.UpstreamID, Endpoint: row.Endpoint}, classifyLookup(err)
	}
}

func (s registryReader) ResolveA2ATask(ctx context.Context, p identity.Actor, capabilityID, id string) (gateway.A2ATaskRoute, error) {
	switch s.driver {
	case "sqlite":
		row, err := sqlitegen.New(s.db).ResolveA2ATask(ctx, sqlitegen.ResolveA2ATaskParams{ID: id, Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, CapabilityID: capabilityID})
		return gateway.A2ATaskRoute{Endpoint: row.Endpoint, UpstreamID: row.UpstreamID, ContextID: row.ContextID, RegistryUpstreamID: row.RegistryUpstreamID}, classifyLookup(err)
	case "mysql":
		row, err := mysqlgen.New(s.db).ResolveA2ATask(ctx, mysqlgen.ResolveA2ATaskParams{ID: id, Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, CapabilityID: capabilityID})
		return gateway.A2ATaskRoute{Endpoint: row.Endpoint, UpstreamID: row.UpstreamID, ContextID: row.ContextID, RegistryUpstreamID: row.RegistryUpstreamID}, classifyLookup(err)
	default:
		row, err := postgresgen.New(s.db).ResolveA2ATask(ctx, postgresgen.ResolveA2ATaskParams{ID: []byte(id), Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, CapabilityID: capabilityID})
		return gateway.A2ATaskRoute{Endpoint: row.Endpoint, UpstreamID: string(row.UpstreamID), ContextID: string(row.ContextID), RegistryUpstreamID: row.RegistryUpstreamID}, classifyLookup(err)
	}
}

func (s registryReader) ResolvePushDelivery(ctx context.Context, hash [sha256.Size]byte) (gateway.PushDelivery, error) {
	switch s.driver {
	case "sqlite":
		row, err := sqlitegen.New(s.db).ResolvePushDelivery(ctx, hash[:])
		return pushDelivery(row), classifyLookup(err)
	case "mysql":
		row, err := mysqlgen.New(s.db).ResolvePushDelivery(ctx, hash[:])
		return pushDelivery(sqlitegen.ResolvePushDeliveryRow(row)), classifyLookup(err)
	default:
		row, err := postgresgen.New(s.db).ResolvePushDelivery(ctx, hash[:])
		return pushDelivery(sqlitegen.ResolvePushDeliveryRow{
			Namespace: row.Namespace, Kind: row.Kind, Subject: row.Subject, CapabilityID: row.CapabilityID,
			TaskID: string(row.TaskID), ID: string(row.ID), RemoteID: row.RemoteID, Endpoint: row.Endpoint,
			UpstreamID: string(row.UpstreamID), ContextID: string(row.ContextID), RegistryUpstreamID: row.RegistryUpstreamID,
			Destination: row.Destination, NotificationToken: row.NotificationToken,
			AccessAuthority: row.AccessAuthority, AccessCredential: row.AccessCredential, RelayUrl: row.RelayUrl,
		}), classifyLookup(err)
	}
}

func pushDelivery(r sqlitegen.ResolvePushDeliveryRow) gateway.PushDelivery {
	return gateway.PushDelivery{
		Owner:      identity.Actor{Namespace: r.Namespace, Principal: identity.Principal{Kind: identity.Kind(r.Kind), SubjectID: r.Subject}},
		Capability: r.CapabilityID, Task: r.TaskID,
		A2ATaskRoute: gateway.A2ATaskRoute{Endpoint: r.Endpoint, UpstreamID: r.UpstreamID, ContextID: r.ContextID, RegistryUpstreamID: r.RegistryUpstreamID},
		PushBinding:  pushBinding(r.ID, r.RemoteID, r.Destination, r.NotificationToken, r.AccessAuthority, r.AccessCredential, r.RelayUrl),
	}
}

func (s registryReader) CheckVirtualServer(ctx context.Context, namespace, serverID string) error {
	var err error
	switch s.driver {
	case "sqlite":
		_, err = sqlitegen.New(s.db).CheckVirtualServer(ctx, sqlitegen.CheckVirtualServerParams{Namespace: namespace, ID: serverID})
	case "mysql":
		_, err = mysqlgen.New(s.db).CheckVirtualServer(ctx, mysqlgen.CheckVirtualServerParams{Namespace: namespace, ID: serverID})
	default:
		_, err = postgresgen.New(s.db).CheckVirtualServer(ctx, postgresgen.CheckVirtualServerParams{Namespace: namespace, ID: serverID})
	}
	return classifyLookup(err)
}

func (s registryReader) A2AFeatures(ctx context.Context, p identity.Actor, id, endpoint string) (bool, bool, error) {
	var row sqlitegen.A2AFeaturesRow
	var err error
	switch s.driver {
	case "sqlite":
		row, err = sqlitegen.New(s.db).A2AFeatures(ctx, sqlitegen.A2AFeaturesParams{Namespace: p.Namespace, CapabilityID: id, Kind: string(p.Kind), Subject: p.SubjectID, Endpoint: endpoint})
	case "mysql":
		value, lookupErr := mysqlgen.New(s.db).A2AFeatures(ctx, mysqlgen.A2AFeaturesParams{Namespace: p.Namespace, CapabilityID: id, Kind: string(p.Kind), Subject: p.SubjectID, Endpoint: endpoint})
		row, err = sqlitegen.A2AFeaturesRow(value), lookupErr
	default:
		value, lookupErr := postgresgen.New(s.db).A2AFeatures(ctx, postgresgen.A2AFeaturesParams{Namespace: p.Namespace, CapabilityID: id, Kind: string(p.Kind), Subject: p.SubjectID, Endpoint: endpoint})
		row, err = sqlitegen.A2AFeaturesRow(value), lookupErr
	}
	return row.Streaming != 0, row.Push != 0, classifyLookup(err)
}

func (s registryReader) DiscoverVirtualServers(ctx context.Context, p identity.Actor, eligible func(gateway.CommandBinding) bool) ([]string, error) {
	switch s.driver {
	case "sqlite":
		rows, err := sqlitegen.New(s.db).DiscoverVirtualServers(ctx, sqlitegen.DiscoverVirtualServersParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID})
		return discoverServers(rows, func(row sqlitegen.DiscoverVirtualServersRow) sqlitegen.DiscoverVirtualServersRow { return row }, eligible), err
	case "mysql":
		rows, err := mysqlgen.New(s.db).DiscoverVirtualServers(ctx, mysqlgen.DiscoverVirtualServersParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID})
		return discoverServers(rows, func(row mysqlgen.DiscoverVirtualServersRow) sqlitegen.DiscoverVirtualServersRow {
			return sqlitegen.DiscoverVirtualServersRow(row)
		}, eligible), err
	default:
		rows, err := postgresgen.New(s.db).DiscoverVirtualServers(ctx, postgresgen.DiscoverVirtualServersParams{Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID})
		return discoverServers(rows, func(row postgresgen.DiscoverVirtualServersRow) sqlitegen.DiscoverVirtualServersRow {
			return sqlitegen.DiscoverVirtualServersRow(row)
		}, eligible), err
	}
}

func discoverServers[T any](rows []T, convert func(T) sqlitegen.DiscoverVirtualServersRow, eligible func(gateway.CommandBinding) bool) []string {
	var ids []string
	for _, element := range rows {
		r := convert(element)
		if len(ids) > 0 && ids[len(ids)-1] == r.ServerID {
			continue
		}
		if r.CommandID == "" || eligible(gateway.CommandBinding{CapabilityID: r.CapabilityID, CapabilityRevision: r.PublicRevision, Target: gateway.CommandTarget{ID: r.CommandID, Revision: r.CommandRevision}}) {
			ids = append(ids, r.ServerID)
		}
	}
	return ids
}

func (s registryReader) GetManagedVirtualServer(ctx context.Context, namespace, id string) (gateway.Publication, error) {
	return readPublication(ctx, s.db, s.driver, namespace, id)
}

func readPublication(ctx context.Context, db sqlitegen.DBTX, database, namespace, id string) (gateway.Publication, error) {
	switch database {
	case "sqlite":
		rows, err := sqlitegen.New(db).ReadPublication(ctx, sqlitegen.ReadPublicationParams{Namespace: namespace, ID: id})
		if err != nil {
			return gateway.Publication{}, err
		}
		return buildPublication(namespace, id, rows, func(row sqlitegen.ReadPublicationRow) sqlitegen.ReadPublicationRow {
			return sqlitegen.ReadPublicationRow(row)
		})
	case "mysql":
		rows, err := mysqlgen.New(db).ReadPublication(ctx, mysqlgen.ReadPublicationParams{Namespace: namespace, ID: id})
		if err != nil {
			return gateway.Publication{}, err
		}
		return buildPublication(namespace, id, rows, func(row mysqlgen.ReadPublicationRow) sqlitegen.ReadPublicationRow {
			return sqlitegen.ReadPublicationRow(row)
		})
	default:
		rows, err := postgresgen.New(db).ReadPublication(ctx, postgresgen.ReadPublicationParams{Namespace: namespace, ID: id})
		if err != nil {
			return gateway.Publication{}, err
		}
		return buildPublication(namespace, id, rows, func(row postgresgen.ReadPublicationRow) sqlitegen.ReadPublicationRow {
			return sqlitegen.ReadPublicationRow(row)
		})
	}
}

func buildPublication[T any](namespace, id string, rows []T, convert func(T) sqlitegen.ReadPublicationRow) (gateway.Publication, error) {
	if len(rows) == 0 {
		return gateway.Publication{}, gateway.ErrNotFound
	}
	server := gateway.VirtualServer{ID: id}
	if len(rows) > 1 {
		server.Tools = make([]gateway.ToolBinding, 0, len(rows))
	}
	for _, element := range rows {
		r := convert(element)
		if r.Alias.Valid {
			server.Tools = append(server.Tools, gateway.ToolBinding{Alias: r.Alias.String, CapabilityID: r.CapabilityID.String, Revision: r.PublicRevision.String})
		}
	}
	return gateway.NewPublication(namespace, server), nil
}

func matchPublication(ctx context.Context, db sqlitegen.DBTX, database, namespace, id, tag string) error {
	current, err := readPublication(ctx, db, database, namespace, id)
	if errors.Is(err, gateway.ErrNotFound) || err == nil && current.ContentTag != tag {
		return gateway.ErrStalePublication
	}
	return err
}

func (s registryReader) ListManagedMcpUpstreamUses(ctx context.Context, namespace, upstreamID string, pageSize int, pageToken string) (gateway.ManagedMcpUpstreamUsesPage, error) {
	return gateway.ReadMcpUpstreamUsesPage(namespace, upstreamID, pageSize, pageToken, func(after gateway.ManagedMcpUpstreamUse, limit int) (bool, []gateway.ManagedMcpUpstreamUse, error) {
		switch s.driver {
		case "sqlite":
			rows, err := sqlitegen.New(s.db).ListManagedMcpUpstreamUses(ctx, sqlitegen.ListManagedMcpUpstreamUsesParams{Namespace: namespace, UpstreamID: upstreamID, AfterCapability: after.CapabilityID, AfterRevision: after.Revision, AfterTool: after.UpstreamTool, AfterServer: after.PublicationID, AfterAlias: after.Alias, PageLimit: int64(limit)})
			if err != nil {
				return false, nil, err
			}
			return upstreamUses(rows, func(row sqlitegen.ListManagedMcpUpstreamUsesRow) sqlitegen.ListManagedMcpUpstreamUsesRow {
				return sqlitegen.ListManagedMcpUpstreamUsesRow(row)
			})
		case "mysql":
			rows, err := mysqlgen.New(s.db).ListManagedMcpUpstreamUses(ctx, mysqlgen.ListManagedMcpUpstreamUsesParams{Namespace: namespace, UpstreamID: upstreamID, AfterCapability: after.CapabilityID, AfterRevision: after.Revision, AfterTool: after.UpstreamTool, AfterServer: after.PublicationID, AfterAlias: after.Alias, Limit: int32(limit)})
			if err != nil {
				return false, nil, err
			}
			return upstreamUses(rows, func(row mysqlgen.ListManagedMcpUpstreamUsesRow) sqlitegen.ListManagedMcpUpstreamUsesRow {
				return sqlitegen.ListManagedMcpUpstreamUsesRow(row)
			})
		default:
			rows, err := postgresgen.New(s.db).ListManagedMcpUpstreamUses(ctx, postgresgen.ListManagedMcpUpstreamUsesParams{Namespace: namespace, UpstreamID: upstreamID, AfterCapability: after.CapabilityID, AfterRevision: after.Revision, AfterTool: after.UpstreamTool, AfterServer: after.PublicationID, AfterAlias: after.Alias, PageLimit: int32(limit)})
			if err != nil {
				return false, nil, err
			}
			return upstreamUses(rows, func(row postgresgen.ListManagedMcpUpstreamUsesRow) sqlitegen.ListManagedMcpUpstreamUsesRow {
				return sqlitegen.ListManagedMcpUpstreamUsesRow(row)
			})
		}
	})
}

func upstreamUses[T any](rows []T, convert func(T) sqlitegen.ListManagedMcpUpstreamUsesRow) (bool, []gateway.ManagedMcpUpstreamUse, error) {
	if len(rows) == 0 {
		return false, nil, nil
	}
	if convert(rows[0]).CapabilityID == "" {
		return true, nil, nil
	}
	return true, convertRows(rows, func(row T) gateway.ManagedMcpUpstreamUse {
		r := convert(row)
		return gateway.ManagedMcpUpstreamUse{CapabilityID: r.CapabilityID, Revision: r.PublicRevision, UpstreamTool: r.UpstreamTool, PublicationID: r.ServerID, Alias: r.Alias}
	}), nil
}

func (s registryReader) ReadConfiguredGrantContext(ctx context.Context, namespace string, source gateway.ConfiguredGrantSource, pageSize int, pageToken string) (gateway.ConfiguredGrantPage, error) {
	return source.ReadPage(namespace, pageSize, pageToken, func(lookup gateway.GrantContextLookup) (gateway.GrantContextResult, error) {
		switch s.driver {
		case "sqlite":
			switch lookup.Kind {
			case gateway.GrantSourceBinding:
				rows, err := sqlitegen.New(s.db).ReadBindingGrants(ctx, sqlitegen.ReadBindingGrantsParams{Alias: lookup.Alias, CapabilityID: lookup.Capability, PublicRevision: lookup.Revision, Namespace: namespace, PublicationID: lookup.Publication, AfterPermission: lookup.AfterPermission, AfterKind: string(lookup.After.Kind), AfterSubject: lookup.After.SubjectID, PageLimit: int64(lookup.Limit)})
				return grantContextResult(rows, func(row sqlitegen.ReadBindingGrantsRow) sqlitegen.ReadBindingGrantsRow {
					return sqlitegen.ReadBindingGrantsRow{Permission: row.Permission, Kind: row.Kind, Subject: row.Subject}
				}, err)
			case gateway.GrantSourceCommand:
				rows, err := sqlitegen.New(s.db).ReadCommandGrants(ctx, sqlitegen.ReadCommandGrantsParams{Namespace: namespace, CapabilityID: lookup.Capability, PublicRevision: lookup.Revision, AfterPermission: lookup.AfterPermission, AfterKind: string(lookup.After.Kind), AfterSubject: lookup.After.SubjectID, PageLimit: int64(lookup.Limit)})
				return grantContextResult(rows, func(row sqlitegen.ReadCommandGrantsRow) sqlitegen.ReadBindingGrantsRow {
					return sqlitegen.ReadBindingGrantsRow{Permission: present(row.Permission), Kind: row.Kind, Subject: row.Subject}
				}, err)
			default:
				rows, err := sqlitegen.New(s.db).ReadA2AGrants(ctx, sqlitegen.ReadA2AGrantsParams{Namespace: namespace, CapabilityID: lookup.Capability, AfterPermission: lookup.AfterPermission, AfterKind: string(lookup.After.Kind), AfterSubject: lookup.After.SubjectID, PageLimit: int64(lookup.Limit)})
				return grantContextResult(rows, func(row sqlitegen.ReadA2AGrantsRow) sqlitegen.ReadBindingGrantsRow {
					return sqlitegen.ReadBindingGrantsRow{Permission: present(row.Permission), Kind: row.Kind, Subject: row.Subject}
				}, err)
			}
		case "mysql":
			switch lookup.Kind {
			case gateway.GrantSourceBinding:
				rows, err := mysqlgen.New(s.db).ReadBindingGrants(ctx, mysqlgen.ReadBindingGrantsParams{Alias: lookup.Alias, CapabilityID: lookup.Capability, PublicRevision: lookup.Revision, Namespace: namespace, PublicationID: lookup.Publication, AfterPermission: lookup.AfterPermission, AfterKind: string(lookup.After.Kind), AfterSubject: lookup.After.SubjectID, Limit: int32(lookup.Limit)})
				return grantContextResult(rows, func(row mysqlgen.ReadBindingGrantsRow) sqlitegen.ReadBindingGrantsRow {
					return sqlitegen.ReadBindingGrantsRow{Permission: row.Permission, Kind: row.Kind, Subject: row.Subject}
				}, err)
			case gateway.GrantSourceCommand:
				rows, err := mysqlgen.New(s.db).ReadCommandGrants(ctx, mysqlgen.ReadCommandGrantsParams{Namespace: namespace, CapabilityID: lookup.Capability, PublicRevision: lookup.Revision, AfterPermission: lookup.AfterPermission, AfterKind: string(lookup.After.Kind), AfterSubject: lookup.After.SubjectID, Limit: int32(lookup.Limit)})
				return grantContextResult(rows, func(row mysqlgen.ReadCommandGrantsRow) sqlitegen.ReadBindingGrantsRow {
					return sqlitegen.ReadBindingGrantsRow{Permission: present(row.Permission), Kind: row.Kind, Subject: row.Subject}
				}, err)
			default:
				rows, err := mysqlgen.New(s.db).ReadA2AGrants(ctx, mysqlgen.ReadA2AGrantsParams{Namespace: namespace, CapabilityID: lookup.Capability, AfterPermission: lookup.AfterPermission, AfterKind: string(lookup.After.Kind), AfterSubject: lookup.After.SubjectID, Limit: int32(lookup.Limit)})
				return grantContextResult(rows, func(row mysqlgen.ReadA2AGrantsRow) sqlitegen.ReadBindingGrantsRow {
					return sqlitegen.ReadBindingGrantsRow{Permission: present(row.Permission), Kind: row.Kind, Subject: row.Subject}
				}, err)
			}
		default:
			switch lookup.Kind {
			case gateway.GrantSourceBinding:
				rows, err := postgresgen.New(s.db).ReadBindingGrants(ctx, postgresgen.ReadBindingGrantsParams{Alias: lookup.Alias, CapabilityID: lookup.Capability, PublicRevision: lookup.Revision, Namespace: namespace, PublicationID: lookup.Publication, AfterPermission: lookup.AfterPermission, AfterKind: string(lookup.After.Kind), AfterSubject: lookup.After.SubjectID, PageLimit: int32(lookup.Limit)})
				return grantContextResult(rows, func(row postgresgen.ReadBindingGrantsRow) sqlitegen.ReadBindingGrantsRow {
					return sqlitegen.ReadBindingGrantsRow{Permission: row.Permission, Kind: row.Kind, Subject: row.Subject}
				}, err)
			case gateway.GrantSourceCommand:
				rows, err := postgresgen.New(s.db).ReadCommandGrants(ctx, postgresgen.ReadCommandGrantsParams{Namespace: namespace, CapabilityID: lookup.Capability, PublicRevision: lookup.Revision, AfterPermission: lookup.AfterPermission, AfterKind: string(lookup.After.Kind), AfterSubject: lookup.After.SubjectID, PageLimit: int32(lookup.Limit)})
				return grantContextResult(rows, func(row postgresgen.ReadCommandGrantsRow) sqlitegen.ReadBindingGrantsRow {
					return sqlitegen.ReadBindingGrantsRow{Permission: present(row.Permission), Kind: row.Kind, Subject: row.Subject}
				}, err)
			default:
				rows, err := postgresgen.New(s.db).ReadA2AGrants(ctx, postgresgen.ReadA2AGrantsParams{Namespace: namespace, CapabilityID: lookup.Capability, AfterPermission: lookup.AfterPermission, AfterKind: string(lookup.After.Kind), AfterSubject: lookup.After.SubjectID, PageLimit: int32(lookup.Limit)})
				return grantContextResult(rows, func(row postgresgen.ReadA2AGrantsRow) sqlitegen.ReadBindingGrantsRow {
					return sqlitegen.ReadBindingGrantsRow{Permission: present(row.Permission), Kind: row.Kind, Subject: row.Subject}
				}, err)
			}
		}
	})
}

func grantContextResult[T any](rows []T, convert func(T) sqlitegen.ReadBindingGrantsRow, err error) (gateway.GrantContextResult, error) {
	if err != nil || len(rows) == 0 {
		return gateway.GrantContextResult{}, err
	}
	first := convert(rows[0])
	result := gateway.GrantContextResult{Found: true, Permission: first.Permission.String}
	if first.Kind.Valid {
		result.Principals = convertRows(rows, func(row T) gateway.ConfiguredGrantPrincipal {
			r := convert(row)
			return gateway.ConfiguredGrantPrincipal{Kind: identity.Kind(r.Kind.String), SubjectID: r.Subject.String}
		})
	}
	return result, nil
}

func present(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
