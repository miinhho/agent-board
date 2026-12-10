import type { RunSummaryPage, TaskPage } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { List, ListItem } from "@astryxdesign/core/List";
import { Text } from "@astryxdesign/core/Text";
import { TextInput } from "@astryxdesign/core/TextInput";
import { colorVars, spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { useState } from "react";
import type { FormEvent } from "react";
import type { ApiResult } from "../../server/session.server";
import type { ExecutionSearch } from "./execution-search";
import { ExecutionLink, Problem, Time, executionStyles, runStateLabel } from "./execution-ui";
import { scheduleLabels } from "./task-spec";

const styles = stylex.create({
  lists: {
    display: "grid",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      "@media (min-width: 68rem)": "repeat(2, minmax(0, 1fr))",
    },
    gap: spacingVars["--spacing-6"],
  },
  filter: { display: "flex", flexWrap: "wrap", alignItems: "end", gap: spacingVars["--spacing-2"] },
  pane: {
    backgroundColor: colorVars["--color-background-surface"],
    padding: spacingVars["--spacing-4"],
  },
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
  search,
  onSearch,
  refresh,
}: {
  tasks: ApiResult<TaskPage>;
  runs: ApiResult<RunSummaryPage>;
  search: ExecutionSearch;
  onSearch: (search: ExecutionSearch) => void;
  refresh: () => void;
}) {
  return (
    <section {...stylex.props(styles.lists)} aria-label="Execution records">
      <section
        {...stylex.props(styles.pane, executionStyles.stack)}
        aria-labelledby="tasks-heading"
      >
        <header {...stylex.props(executionStyles.header)}>
          <Heading level={3} id="tasks-heading">
            Tasks
          </Heading>
          <ExecutionLink search={{ ...search, create: true }}>Create Task</ExecutionLink>
        </header>
        <Filter
          key={search.workspace}
          label="Workspace ID"
          filter="workspace"
          page="taskPage"
          search={search}
          onSearch={onSearch}
        />
        {tasks.ok ? (
          tasks.value.tasks.length ? (
            <List hasDividers edge="flush" density="compact">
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
                      {task.executable && (
                        <>
                          {task.id}
                          <br />
                        </>
                      )}
                      {scheduleLabels[task.scheduleKind]}
                      {task.workspaceIdOmitted
                        ? " · Workspace reference omitted"
                        : task.workspaceId
                          ? ` · Workspace ${task.workspaceId}`
                          : ""}
                      {task.createdAt && (
                        <>
                          {" "}
                          · <Time value={task.createdAt} />
                        </>
                      )}
                    </Text>
                  }
                />
              ))}
            </List>
          ) : (
            <Text as="p" type="supporting">
              {tasks.value.nextPageToken || search.taskPage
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
      </section>
      <section {...stylex.props(styles.pane, executionStyles.stack)} aria-labelledby="runs-heading">
        <Heading level={3} id="runs-heading">
          Runs
        </Heading>
        <Filter
          key={search.runTask}
          label="Task ID"
          filter="runTask"
          page="runPage"
          search={search}
          onSearch={onSearch}
        />
        {runs.ok ? (
          runs.value.runs.length ? (
            <List hasDividers edge="flush" density="compact">
              {runs.value.runs.map((run) => (
                <ListItem
                  key={run.id}
                  label={
                    <ExecutionLink id={`run-${run.id}`} search={{ ...search, run: run.id }}>
                      {run.id}
                    </ExecutionLink>
                  }
                  endContent={<Text weight="semibold">{runStateLabel(run.state)}</Text>}
                  description={
                    <Text type="supporting" display="block">
                      Task {run.taskId}
                      {run.createdAt && (
                        <>
                          {" "}
                          · <Time value={run.createdAt} />
                        </>
                      )}
                    </Text>
                  }
                />
              ))}
            </List>
          ) : (
            <Text as="p" type="supporting">
              {runs.value.nextPageToken || search.runPage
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
      </section>
    </section>
  );
}
