import { Button } from "@astryxdesign/core/Button";
import { BreadcrumbItem, Breadcrumbs } from "@astryxdesign/core/Breadcrumbs";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Link, createLink } from "@tanstack/react-router";
import { useRef } from "react";
import type { ApiResult } from "../../server/session.server";
import { ExecutionLists } from "./ExecutionLists";
import { RunDetail } from "./RunDetail";
import { TaskDetail } from "./TaskDetail";
import { TaskEditor } from "./TaskEditor";
import type { ExecutionSearch } from "./execution-search";
import type { ExecutionView } from "./execution.server";
import { ExecutionLink, Problem, executionStyles } from "./execution-ui";
import { useExecutionNavigation } from "./use-execution-navigation";

const Ancestor = createLink(BreadcrumbItem);
const styles = stylex.create({
  workArea: { containerType: "inline-size", inlineSize: "100%" },
  breadcrumb: { minInlineSize: 0, maxInlineSize: "100%", overflowWrap: "anywhere" },
  heading: { minInlineSize: 0, overflowWrap: "anywhere" },
});

export function ExecutionConsole({
  subject,
  namespace,
  result,
  search,
  onSearch,
  onActionNavigate,
  refresh,
}: {
  subject: string;
  namespace: string;
  result: ApiResult<ExecutionView>;
  search: ExecutionSearch;
  onSearch: (next: ExecutionSearch) => void;
  onActionNavigate: (next: ExecutionSearch) => void;
  refresh: () => void;
}) {
  const pane = useRef<HTMLElement>(null);
  const selected = Boolean(search.create || search.run || search.task);
  const lists = { ...search, create: undefined, task: undefined, run: undefined };
  const detail = result.ok ? result.value : undefined;
  const page = search.create
    ? "Create Task"
    : search.run
      ? "Run"
      : search.task
        ? "Task"
        : "Execution";
  const taskName =
    detail?.mode === "run"
      ? detail.taskName
      : detail?.mode === "task" && detail.task.ok
        ? detail.task.value.spec.argv[0]
        : undefined;
  const parentTask = detail?.mode === "run" && detail.run.ok ? detail.run.value.taskId : undefined;
  const inventory = search.runTask ? { ...lists, runTask: undefined, runPage: undefined } : lists;
  const view = search.create
    ? "create"
    : search.run
      ? `run-${search.run}`
      : search.task
        ? `task-${search.task}`
        : search.runTask
          ? "comparison"
          : "inventory";
  const { key, listSource, returnToList } = useExecutionNavigation(pane, view, selected, lists);

  return (
    <section ref={pane} aria-label={page} {...stylex.props(executionStyles.stack, styles.workArea)}>
      {selected && (
        <Breadcrumbs label="Execution breadcrumbs" variant="supporting">
          <Ancestor
            to="/"
            search={inventory}
            preload={false}
            isCurrent={false}
            activeOptions={{ exact: true }}
          >
            Execution
          </Ancestor>
          {!search.create && parentTask && (
            <Ancestor
              to="/"
              search={{ ...lists, task: parentTask }}
              preload={false}
              isCurrent={false}
              activeOptions={{ exact: true }}
              xstyle={styles.breadcrumb}
            >
              {taskName || "Task"}
            </Ancestor>
          )}
          <BreadcrumbItem isCurrent>{page}</BreadcrumbItem>
        </Breadcrumbs>
      )}
      {(selected || !search.runTask || detail?.mode !== "lists") && (
        <header {...stylex.props(executionStyles.header)}>
          <Heading level={1} tabIndex={-1} xstyle={styles.heading}>
            {taskName ? `${page}: ${taskName}` : page}
          </Heading>
          {!selected && <Button label="Refresh lists" size="sm" onClick={refresh} />}
        </header>
      )}
      {selected && (
        <nav {...stylex.props(executionStyles.row)} aria-label="Execution return">
          <Link
            to="/"
            search={lists}
            state={{ executionReturnFor: key }}
            preload={false}
            onClick={returnToList}
            {...stylex.props(executionStyles.link)}
          >
            {search.run && !search.create ? "Back to runs" : "Back to Execution"}
          </Link>
          {parentTask && (
            <ExecutionLink search={{ ...lists, runTask: parentTask, runPage: undefined }}>
              Runs for this Task
            </ExecutionLink>
          )}
        </nav>
      )}
      {!result.ok ? (
        <Problem reason={result.reason} retry={refresh} />
      ) : result.value.mode === "lists" ? (
        <ExecutionLists
          tasks={result.value.tasks}
          runs={result.value.runs}
          taskName={result.value.taskName}
          search={search}
          listSource={listSource}
          onSearch={onSearch}
          refresh={refresh}
        />
      ) : result.value.mode === "create" ? (
        <TaskEditor
          onCreated={(task) => onActionNavigate({ ...lists, task })}
          namespace={namespace}
        />
      ) : result.value.mode === "task" ? (
        result.value.task.ok ? (
          <TaskDetail
            key={result.value.task.value.id}
            task={result.value.task.value}
            subject={subject}
            namespace={namespace}
            search={search}
            onStarted={(run) => onActionNavigate({ ...search, run })}
          />
        ) : (
          <Problem reason={result.value.task.reason} retry={refresh} />
        )
      ) : result.value.run.ok ? (
        <RunDetail
          key={result.value.run.value.id}
          run={result.value.run.value}
          attempts={result.value.attempts}
          namespace={namespace}
          refresh={refresh}
        />
      ) : (
        <Problem reason={result.value.run.reason} retry={refresh} />
      )}
    </section>
  );
}
