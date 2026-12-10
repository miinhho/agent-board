import { RpcError, RpcStatus, type TaskPage } from "@agent-board/sdk";

export type TaskDiscoveryPage = TaskPage | { resumeToken: string };

export async function searchTaskPage(
  startToken: string | undefined,
  load: (pageToken: string | undefined, deadline: number) => Promise<TaskPage>,
  signal: AbortSignal,
): Promise<TaskDiscoveryPage> {
  const deadline = Date.now() + 2_000;
  const visited = new Set([startToken ?? ""]);
  let token = startToken;
  // Bound both elapsed time and work when many scans finish quickly.
  for (let batch = 0; batch < 8 && Date.now() < deadline; batch++) {
    try {
      const page = await load(token, deadline);
      if (page.tasks.length || !page.nextPageToken) return page;
      if (visited.has(page.nextPageToken)) {
        throw new RpcError(RpcStatus.DATA_LOSS, "Execution repeated a Task page token");
      }
      token = page.nextPageToken;
      visited.add(token);
    } catch (error) {
      if (
        signal.aborted ||
        !(error instanceof RpcError) ||
        error.code !== RpcStatus.DEADLINE_EXCEEDED ||
        Date.now() < deadline
      ) {
        throw error;
      }
      break;
    }
  }
  return { resumeToken: token ?? "" };
}
