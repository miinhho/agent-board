import type { RunSummaryPage } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { List, ListItem } from "@astryxdesign/core/List";
import { Text } from "@astryxdesign/core/Text";
import { TextInput } from "@astryxdesign/core/TextInput";
import {
  Table,
  TableBody,
  TableCell,
  TableHeader,
  TableHeaderCell,
  TableRow,
} from "@astryxdesign/core/Table";
import { spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { createLink, Link, useRouter } from "@tanstack/react-router";
import { useState } from "react";
import type { FormEvent, MouseEvent, ReactNode } from "react";
import type { ApiResult } from "../../server/session.server";
import type { ExecutionSearch } from "./execution-search";
import { ExecutionLink, Problem, Time, executionStyles } from "./execution-ui";
import { RunOutcome } from "./RunStatus";
import { runElapsed } from "./run-elapsed";
import type { TaskDiscoveryPage } from "./task-discovery";
import { scheduleLabels } from "./task-spec";
import type { ExecutionListSource } from "./use-execution-navigation";

const ActionLink = createLink(Button);
const styles = stylex.create({
  lists: {
    display: "grid",
    gridTemplateColumns: "minmax(0, 1fr)",
    alignItems: "start",
    gap: spacingVars["--spacing-7"],
    minWidth: 0,
  },
  overview: {
    gridTemplateColumns: {
      default: null,
      "@container (min-width: 57rem)": "minmax(17rem, min(34%, 40rem)) minmax(0, 1fr)",
    },
  },
  wrap: { minInlineSize: 0, overflowWrap: "anywhere" },
  elapsed: { whiteSpace: "nowrap" },
  filter: { display: "flex", flexWrap: "wrap", alignItems: "end", gap: spacingVars["--spacing-2"] },
  disclosure: { cursor: "pointer", marginBlockEnd: spacingVars["--spacing-2"] },
});

type PageName = "taskPage" | "runPage";

const taskResultsId = "execution-task-results";

function TaskPageLink({ search, children }: { search: ExecutionSearch; children: ReactNode }) {
  const router = useRouter();

  async function activate(event: MouseEvent<HTMLAnchorElement>) {
    if (event.button !== 0 || event.ctrlKey || event.metaKey || event.altKey || event.shiftKey)
      return;
    const href = event.currentTarget.href;
    event.preventDefault();
    await router.navigate({ to: "/", search });
    if (window.location.href === href) document.getElementById(taskResultsId)?.focus();
  }

  return (
    <Link
      to="/"
      search={search}
      preload={false}
      onClick={activate}
      {...stylex.props(executionStyles.link)}
    >
      {children}
    </Link>
  );
}

function RunFilter({
  search,
  onSearch,
}: {
  search: ExecutionSearch;
  onSearch: (search: ExecutionSearch) => void;
}) {
  const [value, setValue] = useState(search.runTask ?? "");

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const nextFilter = value.trim();
    if (nextFilter.length > 4096) return;
    onSearch({ ...search, runTask: nextFilter || undefined, runPage: undefined });
  }

  return (
    <form
      {...stylex.props(styles.filter)}
      onSubmit={handleSubmit}
      aria-label="Filter runs by Task ID"
    >
      <TextInput
        label="Task ID"
        value={value}
        onChange={setValue}
        width="15rem"
        size="sm"
        hasSpellCheck={false}
        status={
          value.trim().length > 4096
            ? { type: "error", message: "Use an ID no longer than 4096 characters." }
            : undefined
        }
      />
      <Button type="submit" label="Filter" size="sm" />
      {search.runTask && (
        <ExecutionLink search={{ ...search, runTask: undefined, runPage: undefined }}>
          Clear filter
        </ExecutionLink>
      )}
    </form>
  );
}

function TaskFilters({
  search,
  onSearch,
}: {
  search: ExecutionSearch;
  onSearch: (search: ExecutionSearch) => void;
}) {
  const [executable, setExecutable] = useState(search.executable ?? "");
  const [workspace, setWorkspace] = useState(search.workspace ?? "");
  const valid =
    new TextEncoder().encode(executable.trim()).length <= 512 &&
    new TextEncoder().encode(workspace).length <= 512;
  const first = { ...search, taskPage: undefined, taskResume: undefined };

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (valid) {
      onSearch({
        ...first,
        executable: executable.trim() || undefined,
        workspace: workspace || undefined,
      });
    }
  }

  return (
    <form {...stylex.props(styles.filter)} onSubmit={submit} aria-label="Find Tasks">
      <TextInput
        label="Command executable"
        value={executable}
        onChange={setExecutable}
        width="15rem"
        size="sm"
        hasSpellCheck={false}
      />
      <TextInput
        label="Workspace ID"
        value={workspace}
        onChange={setWorkspace}
        width="15rem"
        size="sm"
        hasSpellCheck={false}
      />
      <Button type="submit" label="Find Tasks" size="sm" />
      {(search.workspace || search.executable) && (
        <ExecutionLink search={{ ...first, executable: undefined, workspace: undefined }}>
          Clear filters
        </ExecutionLink>
      )}
      {!valid && <p role="alert">Use at most 512 bytes per filter.</p>}
    </form>
  );
}

function Pager({ search, page, next }: { search: ExecutionSearch; page: PageName; next?: string }) {
  const taskPagination = page === "taskPage";
  const group = taskPagination ? "Tasks" : "Runs";
  const PageLink = taskPagination ? TaskPageLink : ExecutionLink;
  const hasResume = taskPagination && Boolean(search.taskResume);
  const pageStart = taskPagination ? { ...search, taskResume: undefined } : search;
  if (!search[page] && !next && !hasResume) return null;
  return (
    <nav aria-label={`${group} pagination`} {...stylex.props(executionStyles.row)}>
      {(search[page] || hasResume) && (
        <PageLink search={{ ...pageStart, [page]: undefined }}>First page</PageLink>
      )}
      {next && <PageLink search={{ ...pageStart, [page]: next }}>Next page</PageLink>}
    </nav>
  );
}

export function ExecutionLists({
  tasks,
  runs,
  taskName,
  search,
  listSource,
  onSearch,
  refresh,
}: {
  tasks: ApiResult<TaskDiscoveryPage> | null;
  runs: ApiResult<RunSummaryPage>;
  taskName?: string;
  search: ExecutionSearch;
  listSource?: ExecutionListSource;
  onSearch: (search: ExecutionSearch) => void;
  refresh: () => void;
}) {
  const knownTasks = new Map(
    runs.ok ? runs.value.parents.map((task) => [task.id, task.executable]) : [],
  );
  const taskPage = tasks?.ok ? tasks.value : undefined;
  return (
    <section
      {...stylex.props(styles.lists, tasks && styles.overview)}
      aria-label="Execution records"
    >
      {tasks && (
        <section {...stylex.props(executionStyles.stack)} aria-labelledby="tasks-heading">
          <header {...stylex.props(executionStyles.header)}>
            <Heading level={2} id="tasks-heading" tabIndex={-1}>
              Tasks
            </Heading>
            <ActionLink
              as="a"
              to="/"
              search={{ ...search, create: true }}
              preload={false}
              label="Create Task"
              variant="primary"
            />
          </header>
          <TaskFilters
            key={JSON.stringify([search.executable, search.workspace])}
            search={search}
            onSearch={onSearch}
          />
          <section
            id={taskResultsId}
            tabIndex={-1}
            {...stylex.props(executionStyles.stack)}
            aria-label="Task results"
          >
            {tasks.ok ? (
              "resumeToken" in tasks.value ? (
                <>
                  <output>Search incomplete. Continue to look for more Tasks.</output>
                  {tasks.value.resumeToken &&
                  tasks.value.resumeToken !== (search.taskResume ?? search.taskPage) ? (
                    <TaskPageLink search={{ ...search, taskResume: tasks.value.resumeToken }}>
                      Continue search
                    </TaskPageLink>
                  ) : (
                    <Button label="Continue search" onClick={refresh} />
                  )}
                </>
              ) : tasks.value.tasks.length ? (
                <List hasDividers edge="flush">
                  {tasks.value.tasks.map((task) => (
                    <ListItem
                      key={task.id}
                      label={
                        <Link
                          to="/"
                          search={{ ...search, task: task.id }}
                          state={
                            listSource && {
                              executionRowSource: { ...listSource, rowId: `task-${task.id}` },
                            }
                          }
                          preload={false}
                          id={`task-${task.id}`}
                          {...stylex.props(executionStyles.link, styles.wrap)}
                        >
                          {task.executable || task.id}
                        </Link>
                      }
                      description={
                        <>
                          <Text type="supporting" display="block">
                            {scheduleLabels[task.scheduleKind]}
                            {task.workspaceIdOmitted
                              ? " · Workspace reference omitted"
                              : task.workspaceId
                                ? ` · Workspace ${task.workspaceId}`
                                : ""}
                          </Text>
                          <Text type="supporting" display="block">
                            <Time value={task.createdAt} compact /> · {task.id}
                          </Text>
                        </>
                      }
                      endContent={
                        <ExecutionLink
                          label={`View runs for ${task.executable || task.id}`}
                          search={{ ...search, runTask: task.id, runPage: undefined }}
                        >
                          View runs
                        </ExecutionLink>
                      }
                    />
                  ))}
                </List>
              ) : (
                <Text as="p" color="secondary">
                  {search.taskPage
                    ? "No Tasks on this page."
                    : search.workspace || search.executable
                      ? "No Tasks match these filters."
                      : "No Tasks yet."}
                </Text>
              )
            ) : (
              <Problem reason={tasks.reason} retry={refresh} />
            )}
          </section>
          <Pager
            search={search}
            page="taskPage"
            next={taskPage && "nextPageToken" in taskPage ? taskPage.nextPageToken : undefined}
          />
        </section>
      )}
      <section {...stylex.props(executionStyles.stack)} aria-label="Runs">
        <header {...stylex.props(executionStyles.header)}>
          <Heading level={search.runTask ? 1 : 2} id="runs-heading" tabIndex={-1}>
            {search.runTask
              ? taskName
                ? `Runs for ${taskName}`
                : "Runs for selected task"
              : "Recent runs"}
          </Heading>
          {search.runTask && (
            <nav aria-label="Run history actions" {...stylex.props(executionStyles.row)}>
              <ExecutionLink search={{ ...search, runTask: undefined, runPage: undefined }}>
                All tasks and runs
              </ExecutionLink>
              <Button label="Refresh runs" size="sm" onClick={refresh} />
            </nav>
          )}
        </header>
        {search.runTask && (
          <ExecutionLink search={{ ...search, task: search.runTask }}>
            Open task definition
          </ExecutionLink>
        )}
        {runs.ok ? (
          runs.value.runs.length ? (
            <Table
              id="execution-run-comparison"
              aria-label="Run comparison"
              density="compact"
              hasHover
            >
              <TableHeader>
                <TableRow>
                  {!search.runTask && <TableHeaderCell>Task</TableHeaderCell>}
                  <TableHeaderCell>Created (UTC)</TableHeaderCell>
                  <TableHeaderCell>Result</TableHeaderCell>
                  <TableHeaderCell>Run elapsed</TableHeaderCell>
                </TableRow>
              </TableHeader>
              <TableBody>
                {runs.value.runs.map((run) => (
                  <TableRow key={run.id}>
                    {!search.runTask && (
                      <TableCell>
                        <ExecutionLink
                          search={{ ...search, runTask: run.taskId, runPage: undefined }}
                        >
                          {knownTasks.get(run.taskId) || run.taskId}
                        </ExecutionLink>
                        {knownTasks.get(run.taskId) && (
                          <Text type="supporting" display="block">
                            {run.taskId}
                          </Text>
                        )}
                      </TableCell>
                    )}
                    <TableCell>
                      <Link
                        to="/"
                        search={{ ...search, run: run.id }}
                        state={
                          listSource && {
                            executionRowSource: { ...listSource, rowId: `run-${run.id}` },
                          }
                        }
                        preload={false}
                        id={`run-${run.id}`}
                        {...stylex.props(executionStyles.link)}
                      >
                        {run.createdAt ? (
                          <Time value={run.createdAt} compact />
                        ) : (
                          `Run ${run.id.slice(0, 8)}…`
                        )}
                      </Link>
                    </TableCell>
                    <TableCell>
                      <RunOutcome state={run.state} />
                    </TableCell>
                    <TableCell>
                      <Text hasTabularNumbers xstyle={styles.elapsed}>
                        {runElapsed(run.createdAt, run.finishedAt)}
                      </Text>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          ) : (
            <Text as="p" color="secondary">
              {search.runPage
                ? "No Runs on this page."
                : search.runTask
                  ? "No Runs match this Task."
                  : "No Runs yet."}
            </Text>
          )
        ) : (
          <Problem reason={runs.reason} retry={refresh} />
        )}
        <Pager
          search={search}
          page="runPage"
          next={runs.ok ? runs.value.nextPageToken : undefined}
        />
        <details>
          <summary {...stylex.props(styles.disclosure)}>Find runs by Task ID</summary>
          <RunFilter key={search.runTask} search={search} onSearch={onSearch} />
        </details>
      </section>
    </section>
  );
}
