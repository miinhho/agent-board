import { Execution } from "./execution";
import { Gateway } from "./gateway";
import { ExecutionServiceClient } from "./gen/execution/v1/execution";
import { ExecutionWorkloadAssignmentServiceClient } from "./gen/execution/v1/workload_assignment";
import { GatewayServiceClient } from "./gen/gateway/v1/gateway";
import { InboxServiceClient } from "./gen/inbox/v1/inbox";
import { WorkspaceCreatePolicyServiceClient } from "./gen/workspace/v1/create_policy";
import { WorkspaceServiceClient } from "./gen/workspace/v1/workspace";
import { Inbox } from "./inbox";
import { type AgentBoardOptions, Transports } from "./transport";
import { Workspaces } from "./workspaces";

export class AgentBoard {
	readonly #transports = new Transports();
	readonly gateway: Gateway;
	readonly inbox: Inbox;
	readonly workspaces: Workspaces;
	readonly execution: Execution;

	constructor(options: AgentBoardOptions) {
		if (typeof options.namespace !== "string" || !options.namespace)
			throw new TypeError("Agent Board namespace is required");
		this.gateway = new Gateway(
			this.#transports.role(options, "gateway", GatewayServiceClient),
		);
		this.inbox = new Inbox(
			this.#transports.role(options, "inbox", InboxServiceClient),
		);
		this.workspaces = new Workspaces(
			this.#transports.role(options, "workspaces", WorkspaceServiceClient),
			this.#transports.role(
				options,
				"workspaces",
				WorkspaceCreatePolicyServiceClient,
			),
		);
		this.execution = new Execution(
			this.#transports.role(options, "execution", ExecutionServiceClient),
			this.#transports.role(
				options,
				"execution",
				ExecutionWorkloadAssignmentServiceClient,
			),
		);
	}

	/** Close local transports only, without acting on remote resources. */
	close(): void {
		this.#transports.close();
	}
}
