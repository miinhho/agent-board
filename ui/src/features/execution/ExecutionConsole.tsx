import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { useEffect, useRef } from "react";
import type { ApiResult } from "../../server/session.server";
import { ExecutionLists } from "./ExecutionLists";
import { RunDetail } from "./RunDetail";
import { TaskDetail } from "./TaskDetail";
import { TaskEditor } from "./TaskEditor";
import type { ExecutionSearch } from "./execution-search";
import type { ExecutionView } from "./execution.server";
import { ExecutionLink, Problem, executionStyles } from "./execution-ui";

const styles = stylex.create({
  workbench: { marginBlockStart: spacingVars["--spacing-6"] },
  detail: { maxWidth: "64rem" },
});

export function ExecutionConsole({
  namespace,
  result,
  search,
  onSearch,
  onActionNavigate,
  refresh,
}: {
  namespace: string;
  result: ApiResult<ExecutionView>;
  search: ExecutionSearch;
  onSearch: (next: ExecutionSearch) => void;
  onActionNavigate: (next: ExecutionSearch) => void;
  refresh: () => void;
}) {
  const pane = useRef<HTMLElement>(null);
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
    const focus = (!selected && prior ? document.getElementById(prior) : null) ?? pane.current;
    focus?.focus({ preventScroll: true });
  }, [selected]);

  const lists = { ...search, create: undefined, task: undefined, run: undefined };
  const title = search.create
    ? "Create Task"
    : search.run
      ? "Run"
      : search.task
        ? "Task"
        : "Execution";

  return (
    <section
      ref={pane}
      tabIndex={-1}
      aria-labelledby="execution-heading"
      {...stylex.props(
        executionStyles.stack,
        styles.workbench,
        selected ? styles.detail : undefined,
      )}
    >
      {selected && (
        <nav {...stylex.props(executionStyles.row)} aria-label="Execution navigation">
          <ExecutionLink search={lists}>Back to Execution</ExecutionLink>
          {search.run && search.task && (
            <ExecutionLink search={{ ...search, run: undefined }}>Back to Task</ExecutionLink>
          )}
        </nav>
      )}
      <header {...stylex.props(executionStyles.header)}>
        <Heading level={2} id="execution-heading">
          {title}
        </Heading>
        {!selected && <Button label="Refresh lists" size="sm" onClick={refresh} />}
      </header>
      {!result.ok ? (
        <Problem reason={result.reason} retry={refresh} />
      ) : result.value.mode === "lists" ? (
        <ExecutionLists
          tasks={result.value.tasks}
          runs={result.value.runs}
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
          search={search}
          refresh={refresh}
        />
      ) : (
        <Problem reason={result.value.run.reason} retry={refresh} />
      )}
    </section>
  );
}
