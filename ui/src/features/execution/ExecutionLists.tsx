import type { RunSummaryPage, TaskPage } from "@agent-board/sdk";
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
import { createLink, Link } from "@tanstack/react-router";
import { useState } from "react";
import type { FormEvent } from "react";
import type { ApiResult } from "../../server/session.server";
import type { ExecutionSearch } from "./execution-search";
import { ExecutionLink, Problem, Time, executionStyles, runStateLabel } from "./execution-ui";
import { runElapsed } from "./run-elapsed";
import { scheduleLabels } from "./task-spec";

const ActionLink = createLink(Button);
const styles = stylex.create({
  lists: { display: "grid", gap: spacingVars["--spacing-7"], minWidth: 0 },
  elapsed: { whiteSpace: "nowrap" },
  filter: { display: "flex", flexWrap: "wrap", alignItems: "end", gap: spacingVars["--spacing-2"] },
  disclosure: { cursor: "pointer", marginBlockEnd: spacingVars["--spacing-2"] },
});

type FilterName = "workspace" | "runTask";
type PageName = "taskPage" | "runPage";

function Filter({
  label,
  filter,
  page,
  search,
  onSearch,
}: {
  label: string;
  filter: FilterName;
  page: PageName;
  search: ExecutionSearch;
  onSearch: (search: ExecutionSearch) => void;
}) {
  const [value, setValue] = useState(search[filter] ?? "");

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const nextFilter = value.trim();
    if (nextFilter.length > 4096) return;
    onSearch({ ...search, [filter]: nextFilter || undefined, [page]: undefined });
  }

  return (
    <form
      {...stylex.props(styles.filter)}
      onSubmit={handleSubmit}
      aria-label={`Filter by ${label}`}
    >
      <TextInput
        label={label}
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
      {search[filter] && (
        <ExecutionLink search={{ ...search, [filter]: undefined, [page]: undefined }}>
          Clear filter
        </ExecutionLink>
      )}
    </form>
  );
}

function Pager({ search, page, next }: { search: ExecutionSearch; page: PageName; next?: string }) {
  const group = page === "taskPage" ? "Tasks" : "Runs";
  if (!search[page] && !next) return null;
  return (
    <nav aria-label={`${group} pagination`} {...stylex.props(executionStyles.row)}>
      {search[page] && (
        <ExecutionLink search={{ ...search, [page]: undefined }}>First page</ExecutionLink>
      )}
      {next && <ExecutionLink search={{ ...search, [page]: next }}>Next page</ExecutionLink>}
    </nav>
  );
}

export function ExecutionLists({
  tasks,
  runs,
  taskName,
  search,
  onSearch,
  refresh,
}: {
  tasks: ApiResult<TaskPage> | null;
  runs: ApiResult<RunSummaryPage>;
  taskName?: string;
  search: ExecutionSearch;
  onSearch: (search: ExecutionSearch) => void;
  refresh: () => void;
}) {
  const knownTasks = new Map(
    tasks?.ok ? tasks.value.tasks.map((task) => [task.id, task.executable]) : [],
  );
  return (
    <section {...stylex.props(styles.lists)} aria-label="Execution records">
      {tasks && (
        <section {...stylex.props(executionStyles.stack)} aria-labelledby="tasks-heading">
          <header {...stylex.props(executionStyles.header)}>
            <Heading level={2} id="tasks-heading">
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
          <Text as="p" color="secondary">
            Find a task by its command, then open its run history to compare results.
          </Text>
          {tasks.ok ? (
            tasks.value.tasks.length ? (
              <List hasDividers edge="flush">
                {tasks.value.tasks.map((task) => (
                  <ListItem
                    key={task.id}
                    label={
                      <ExecutionLink id={`task-${task.id}`} search={{ ...search, task: task.id }}>
                        {task.executable || task.id}
                      </ExecutionLink>
                    }
                    description={
                      <Text type="supporting" display="block">
                        {scheduleLabels[task.scheduleKind]}
                        {task.workspaceIdOmitted
                          ? " · Workspace reference omitted"
                          : task.workspaceId
                            ? ` · Workspace ${task.workspaceId}`
                            : ""}
                      </Text>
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
                  : search.workspace
                    ? "No Tasks match this Workspace."
                    : "No Tasks yet."}
              </Text>
            )
          ) : (
            <Problem reason={tasks.reason} retry={refresh} />
          )}
          <Pager
            search={search}
            page="taskPage"
            next={tasks.ok ? tasks.value.nextPageToken : undefined}
          />
          <details open={search.workspace ? true : undefined}>
            <summary {...stylex.props(styles.disclosure)}>Filter by Workspace ID</summary>
            <Filter
              key={search.workspace}
              label="Workspace ID"
              filter="workspace"
              page="taskPage"
              search={search}
              onSearch={onSearch}
            />
          </details>
        </section>
      )}
      <section {...stylex.props(executionStyles.stack)} aria-label="Runs">
        <header {...stylex.props(executionStyles.header)}>
          <Heading level={search.runTask ? 1 : 2}>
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
            <Table density="compact">
              <TableHeader>
                <TableRow>
                  {!search.runTask && <TableHeaderCell>Task</TableHeaderCell>}
                  <TableHeaderCell>Created (UTC)</TableHeaderCell>
                  <TableHeaderCell>Result</TableHeaderCell>
                  <TableHeaderCell>Elapsed</TableHeaderCell>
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
                          {knownTasks.get(run.taskId) || `Task ${run.taskId.slice(0, 8)}…`}
                        </ExecutionLink>
                      </TableCell>
                    )}
                    <TableCell>
                      <Link
                        to="/"
                        search={{ ...search, run: run.id }}
                        state={{ executionRunReturn: true }}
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
                      <Text weight="semibold">{runStateLabel(run.state)}</Text>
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
          <Filter
            key={search.runTask}
            label="Task ID"
            filter="runTask"
            page="runPage"
            search={search}
            onSearch={onSearch}
          />
        </details>
      </section>
    </section>
  );
}
