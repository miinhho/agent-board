import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useState } from "react";
import type { FormEvent } from "react";
import type { ApiResult } from "../../server/session.server";
import { Time } from "../execution/execution-ui";
import { workspaceId } from "./sandbox-input";
import type { SandboxSearch } from "./sandbox-input";
import type { SandboxPage } from "./sandbox-types";
import { SandboxLink, sandboxFailures, sandboxStyles as styles } from "./sandbox-ui";

export function SandboxInventory({
  result,
  search,
  open,
  initialLookup,
  refresh,
}: {
  result: ApiResult<SandboxPage>;
  search: SandboxSearch;
  open: (id: string) => void;
  initialLookup?: string;
  refresh: () => void;
}) {
  const [lookup, setLookup] = useState(initialLookup ?? "");
  const [invalidId, setInvalidId] = useState(false);

  function inspect(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const id = workspaceId.safeParse(lookup.trim());
    if (id.success) open(id.data);
    else setInvalidId(true);
  }

  return (
    <section aria-labelledby="sandbox-inventory" {...stylex.props(styles.inventory, styles.stack)}>
      <header {...stylex.props(styles.row, styles.toolbar)}>
        <Heading level={2} id="sandbox-inventory" tabIndex={-1}>
          Sandbox inventory
        </Heading>
        <nav aria-label="Inventory actions" {...stylex.props(styles.row)}>
          <SandboxLink id="sandbox-create-link" search={{ ...search, create: true }}>
            Create sandbox
          </SandboxLink>
          <Button label="Refresh inventory" size="sm" onClick={refresh} />
        </nav>
      </header>
      <p {...stylex.props(styles.note)}>Select a recorded sandbox to inspect it.</p>
      <details open={initialLookup ? true : undefined}>
        <summary id="sandbox-exact-lookup" {...stylex.props(styles.disclosure)}>
          Open by exact Workspace ID
        </summary>
        <form
          aria-label="Open a sandbox by ID"
          onSubmit={inspect}
          {...stylex.props(styles.form, styles.group)}
        >
          <TextInput
            label="Workspace ID"
            value={lookup}
            onChange={(value) => {
              setLookup(value);
              setInvalidId(false);
            }}
            hasSpellCheck={false}
            status={
              invalidId
                ? { type: "error", message: "Enter a workspace ID of up to 255 bytes." }
                : undefined
            }
          />
          <p {...stylex.props(styles.marginless)}>
            <Button type="submit" label="Open sandbox" />
          </p>
        </form>
      </details>
      {(search.after || (result.ok && result.value.nextAfterWorkspaceId)) && (
        <nav aria-label="Sandbox inventory pages" {...stylex.props(styles.row)}>
          {search.after && (
            <SandboxLink search={{ namespace: search.namespace }}>First page</SandboxLink>
          )}
          {result.ok && result.value.nextAfterWorkspaceId && (
            <SandboxLink
              search={{ namespace: search.namespace, after: result.value.nextAfterWorkspaceId }}
            >
              Next page
            </SandboxLink>
          )}
        </nav>
      )}
      {!result.ok ? (
        <p role="alert">Sandbox inventory could not be loaded. {sandboxFailures[result.reason]}</p>
      ) : result.value.workspaces.length === 0 ? (
        <p>
          {search.after
            ? "No recorded sandboxes on this page."
            : "No recorded sandboxes in this namespace."}
        </p>
      ) : (
        // oxlint-disable-next-line jsx-a11y/no-noninteractive-tabindex -- Keyboard users can scroll the table.
        <section aria-label="Sandbox comparison" tabIndex={0} {...stylex.props(styles.tableRegion)}>
          <table aria-label="Recorded sandboxes" {...stylex.props(styles.table)}>
            <caption {...stylex.props(styles.tableHint)}>
              Scroll horizontally to see all columns.
            </caption>
            <thead>
              <tr>
                <th scope="col" {...stylex.props(styles.cell, styles.idColumn)}>
                  Workspace ID
                </th>
                <th scope="col" {...stylex.props(styles.cell)}>
                  Image
                </th>
                <th scope="col" {...stylex.props(styles.cell, styles.expiryColumn)}>
                  Recorded expiry
                </th>
              </tr>
            </thead>
            <tbody>
              {result.value.workspaces.map(({ id, image, recordedExpiresAt }) => (
                <tr key={id}>
                  <th scope="row" {...stylex.props(styles.cell)}>
                    <SandboxLink id={`sandbox-row-${id}`} search={{ ...search, workspace: id }}>
                      {id}
                    </SandboxLink>
                  </th>
                  <td {...stylex.props(styles.cell)}>{image}</td>
                  <td {...stylex.props(styles.cell)}>
                    <Time value={recordedExpiresAt} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      )}
    </section>
  );
}
