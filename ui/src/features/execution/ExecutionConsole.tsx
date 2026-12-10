import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Link, useRouter, useRouterState } from "@tanstack/react-router";
import { useEffect, useRef } from "react";
import type { MouseEvent } from "react";
import type { ApiResult } from "../../server/session.server";
import { ExecutionLists } from "./ExecutionLists";
import { RunDetail } from "./RunDetail";
import { TaskDetail } from "./TaskDetail";
import { TaskEditor } from "./TaskEditor";
import type { ExecutionSearch } from "./execution-search";
import type { ExecutionView } from "./execution.server";
import { ExecutionLink, Problem, executionStyles } from "./execution-ui";

declare module "@tanstack/history" {
  interface HistoryState {
    executionRunReturn?: boolean;
    executionTaskReturn?: boolean;
  }
}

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
  const router = useRouter();
  const fromRunList = useRouterState({
    select: (state) => state.location.state.executionRunReturn,
  });
  const fromTaskList = useRouterState({
    select: (state) => state.location.state.executionTaskReturn,
  });
  const selected = search.create
    ? "create"
    : search.run
      ? `run-${search.run}`
      : search.task
        ? `task-${search.task}`
        : "";
  const previous = useRef(selected);

  useEffect(() => {
    const prior = previous.current;
    previous.current = selected;
    if (selected === prior) return;
    const resultsHeading =
      prior.startsWith("run-") || search.runTask ? "runs-heading" : "tasks-heading";
    const focus =
      (!selected && (document.getElementById(prior) ?? document.getElementById(resultsHeading))) ||
      pane.current;
    focus?.focus({ preventScroll: true });
  }, [selected, search.runTask]);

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
  const returnToRuns = {
    ...lists,
    runTask: fromRunList
      ? lists.runTask
      : (lists.runTask ??
        (detail?.mode === "run" && detail.run.ok ? detail.run.value.taskId : undefined)),
  };

  function historyReturn(event: MouseEvent<HTMLAnchorElement>) {
    if (
      !router.history.canGoBack() ||
      event.button !== 0 ||
      event.ctrlKey ||
      event.metaKey ||
      event.shiftKey ||
      event.altKey
    )
      return;
    event.preventDefault();
    router.history.back();
  }

  return (
    <section ref={pane} tabIndex={-1} aria-label={page} {...stylex.props(executionStyles.stack)}>
      {selected && (
        <nav {...stylex.props(executionStyles.row)} aria-label="Execution navigation">
          {search.run ? (
            <Link
              to="/"
              search={returnToRuns}
              preload={false}
              onClick={fromRunList ? historyReturn : undefined}
              {...stylex.props(executionStyles.link)}
            >
              Back to runs
            </Link>
          ) : (
            <Link
              to="/"
              search={lists}
              preload={false}
              onClick={fromTaskList ? historyReturn : undefined}
              {...stylex.props(executionStyles.link)}
            >
              Back to Execution
            </Link>
          )}
          {search.run && search.task && (
            <ExecutionLink search={{ ...search, run: undefined }}>Back to Task</ExecutionLink>
          )}
        </nav>
      )}
      {(selected || !search.runTask || detail?.mode !== "lists") && (
        <header {...stylex.props(executionStyles.header)}>
          <Heading level={1}>{taskName ? `${page}: ${taskName}` : page}</Heading>
          {!selected && <Button label="Refresh lists" size="sm" onClick={refresh} />}
        </header>
      )}
      {!result.ok ? (
        <Problem reason={result.reason} retry={refresh} />
      ) : result.value.mode === "lists" ? (
        <ExecutionLists
          tasks={result.value.tasks}
          runs={result.value.runs}
          taskName={result.value.taskName}
          search={search}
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
          taskName={result.value.taskName}
          namespace={namespace}
          search={search}
          refresh={refresh}
        />
      ) : (
        <Problem reason={result.value.run.reason} retry={refresh} />
      )}
    </section>
  );
}
