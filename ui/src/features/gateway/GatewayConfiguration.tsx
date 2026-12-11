import type { A2ACardReceipt, Grant, Upstream } from "@agent-board/sdk";
import { useImperativeAlertDialog } from "@astryxdesign/core/AlertDialog";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import { TextArea } from "@astryxdesign/core/TextArea";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useRef, useState } from "react";
import type { FormEvent, ReactNode } from "react";
import type { ApiResult } from "../../server/session.server";
import { registerGatewayA2ACard, writeGateway } from "./gateway.functions";
import { approvedCardInput, configureInput, maxJsonLength } from "./gateway-input";
import type { ConfigChange } from "./gateway-input";
import { GatewayLink, Problem, gatewayStyles as styles, useGatewayAction } from "./gateway-ui";

const protocols = [
  { value: "mcp", label: "MCP" },
  { value: "a2a", label: "A2A" },
];
const targets = [...protocols, { value: "command", label: "Registered command" }];
const kinds = [
  { value: "user", label: "User" },
  { value: "workload", label: "Workload" },
];
const schemaDefault = '{"type":"object"}';

export function UpstreamConfiguration({
  namespace,
  upstreams,
  refresh,
}: {
  namespace: string;
  upstreams: Upstream[];
  refresh: () => void;
}) {
  const [protocol, setProtocol] = useState<"mcp" | "a2a">("mcp");
  return (
    <section {...stylex.props(styles.stack)}>
      <Heading level={2}>Upstreams</Heading>
      {upstreams.length === 0 ? (
        <p>No upstreams are registered.</p>
      ) : (
        <ConfigTable label="Registered upstreams" columns={["ID", "Protocol", "Endpoint"]}>
          {upstreams.map(({ id, protocol: entryProtocol, endpoint }) => (
            <ConfigRow
              key={id}
              cells={[
                entryProtocol === "mcp" ? (
                  <GatewayLink key="uses" search={{ namespace, area: "upstreams", upstream: id }}>
                    {id}
                  </GatewayLink>
                ) : (
                  id
                ),
                entryProtocol.toUpperCase(),
                endpoint,
              ]}
            />
          ))}
        </ConfigTable>
      )}
      <ApprovedCardRegistration namespace={namespace} refresh={refresh} />
      <Heading level={3}>Register by endpoint URL</Heading>
      <p {...stylex.props(styles.note)}>Using an existing ID and protocol updates its endpoint.</p>
      <ChangeForm
        label="Save upstream"
        success="Upstream saved."
        onSuccess={refresh}
        change={(form) => ({
          operation: "upstream",
          namespace,
          upstream: { id: field(form, "id"), endpoint: field(form, "endpoint"), protocol },
        })}
      >
        <Field label="Upstream ID" name="id" />
        <Selector
          label="Protocol"
          options={protocols}
          value={protocol}
          onChange={(value) => setProtocol(value === "a2a" ? "a2a" : "mcp")}
        />
        <Field label="Endpoint URL" name="endpoint" type="url" />
      </ChangeForm>
    </section>
  );
}

function ApprovedCardRegistration({
  namespace,
  refresh,
}: {
  namespace: string;
  refresh: () => void;
}) {
  const [invalidId, setInvalidId] = useState(false);
  const action = useGatewayAction<A2ACardReceipt>();
  const result = action.result;
  const receipt = result?.ok ? result.value : undefined;

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (action.pending) return;
    const upstreamId = field(new FormData(event.currentTarget), "upstreamId");
    const parsed = approvedCardInput.safeParse({ namespace, upstreamId });
    setInvalidId(!parsed.success);
    if (!parsed.success) {
      action.reset();
      return;
    }
    const response = await action.send(() => registerGatewayA2ACard({ data: parsed.data }));
    if (response?.ok) refresh();
  }

  return (
    <section {...stylex.props(styles.stack)}>
      <Heading level={3}>Register from approved card</Heading>
      <p {...stylex.props(styles.note)}>
        Enter the upstream ID approved for this namespace in your deployment.
      </p>
      <form onSubmit={submit} {...stylex.props(styles.form)}>
        <Field label="Approved upstream ID" name="upstreamId" />
        <section {...stylex.props(styles.row)}>
          <Button
            type="submit"
            label="Register from card"
            variant="primary"
            isLoading={action.pending}
          />
        </section>
        {invalidId && (
          <p role="alert">
            Enter an upstream ID using letters, numbers, dots, underscores, or hyphens.
          </p>
        )}
        {result && !result.ok && <Problem reason={result.reason} />}
        {receipt && (
          <output>
            Registered {receipt.upstream.id} at {receipt.upstream.endpoint}. Streaming:{" "}
            {receipt.streaming ? "supported" : "not supported"}. Push notifications:{" "}
            {receipt.push ? "supported" : "not supported"}.
          </output>
        )}
      </form>
    </section>
  );
}

export function RevisionConfiguration({
  namespace,
  upstreams,
}: {
  namespace: string;
  upstreams: Upstream[];
}) {
  const [target, setTarget] = useState<"mcp" | "a2a" | "command">("mcp");
  const [upstreamId, setUpstreamId] = useState<string | null>(null);
  const a2a = target === "a2a";
  const configured = upstreams.filter((entry) => entry.protocol === target);
  const upstream = configured.find((entry) => entry.id === upstreamId)?.id ?? null;
  return (
    <section {...stylex.props(styles.stack)}>
      <Heading level={2}>{a2a ? "Register an A2A capability" : "Register a tool revision"}</Heading>
      <ChangeForm
        label={a2a ? "Register capability" : "Register revision"}
        success={a2a ? "A2A capability registered." : "Tool revision registered."}
        blocked={target !== "command" && !upstream}
        change={(form) => {
          const base = {
            id: field(form, "id"),
            permission: field(form, "permission"),
            description: field(form, "description"),
          };
          const revision = {
            ...base,
            revision: field(form, "revision"),
            inputSchema: field(form, "inputSchema"),
            outputSchema: field(form, "outputSchema"),
          };
          const capability =
            target === "a2a"
              ? { ...base, target, upstreamId: upstream ?? "" }
              : target === "mcp"
                ? {
                    ...revision,
                    target,
                    upstreamId: upstream ?? "",
                    upstreamTool: field(form, "upstreamTool"),
                  }
                : {
                    ...revision,
                    target,
                    command: {
                      id: field(form, "commandId"),
                      revision: field(form, "commandRevision"),
                    },
                  };
          return { operation: "capability", namespace, capability };
        }}
      >
        <Selector
          label="Target"
          options={targets}
          value={target}
          onChange={(value) => {
            if (value === "mcp" || value === "a2a" || value === "command") setTarget(value);
          }}
        />
        <section {...stylex.props(styles.pair)}>
          <Field label={a2a ? "Capability ID" : "Tool ID"} name="id" />
          {!a2a && <Field label="Public revision" name="revision" />}
        </section>
        <Field label="Permission" name="permission" />
        <Field label="Description" name="description" optional />
        {target === "command" ? (
          <section {...stylex.props(styles.pair)}>
            <Field label="Registered command ID" name="commandId" />
            <Field label="Registered command revision" name="commandRevision" />
          </section>
        ) : (
          <>
            <Selector
              label="Upstream"
              hasClear
              options={configured.map(({ id }) => id)}
              value={upstream}
              onChange={setUpstreamId}
              isRequired
            />
            {configured.length === 0 && (
              <p {...stylex.props(styles.note)}>
                Register an {target.toUpperCase()} upstream first.
              </p>
            )}
            {target === "mcp" && <Field label="Upstream tool name" name="upstreamTool" />}
          </>
        )}
        {a2a ? (
          <p {...stylex.props(styles.note)}>
            A2A capabilities are unversioned and cannot be published as MCP tools.
          </p>
        ) : (
          <>
            <SchemaField label="Input schema" name="inputSchema" />
            <SchemaField label="Output schema" name="outputSchema" />
          </>
        )}
      </ChangeForm>
    </section>
  );
}

export function GrantConfiguration({
  namespace,
  grants,
  refresh,
}: {
  namespace: string;
  grants: ApiResult<Grant[]>;
  refresh: () => void;
}) {
  const [principalKind, setKind] = useState<"user" | "workload">("user");
  const [revoking, setRevoking] = useState<string>();
  const action = useGatewayAction<null>();
  const confirmation = useImperativeAlertDialog();
  const confirmationDialog = useRef<HTMLDialogElement>(null);
  const heading = useRef<HTMLHeadingElement>(null);

  async function revoke(grant: Grant) {
    const { principalKind, subjectId, permission } = grant;
    if (principalKind !== "user" && principalKind !== "workload") return;
    setRevoking(grantKey(grant));
    const result = await action.send(() =>
      writeGateway({
        data: {
          operation: "grant",
          namespace,
          grant: { principalKind, subjectId, permission },
          allowed: false,
        },
      }),
    );
    setRevoking(undefined);
    if (result?.ok) {
      const dialog = confirmationDialog.current;
      const focusHeading = () => heading.current?.focus();
      if (dialog?.open) dialog.addEventListener("close", focusHeading, { once: true });
      else focusHeading();
      refresh();
    }
  }

  function confirmRevoke(grant: Grant) {
    const { principalKind, subjectId, permission } = grant;
    confirmation.show({
      ref: confirmationDialog,
      title: "Revoke grant?",
      description: `This removes the “${permission}” permission from ${principalKind} “${subjectId}”.`,
      actionLabel: "Revoke grant",
      xstyle: styles.wrap,
      onAction: () => {
        confirmation.hide();
        void revoke(grant);
      },
    });
  }

  return (
    <section {...stylex.props(styles.stack)}>
      <h2 ref={heading} tabIndex={-1}>
        Grants
      </h2>
      {!grants.ok ? (
        <Problem reason={grants.reason} retry={refresh} />
      ) : grants.value.length === 0 ? (
        <p>No grants are configured.</p>
      ) : (
        <ConfigTable
          label="Configured grants"
          columns={["Principal", "Subject", "Permission", "Action"]}
        >
          {grants.value.map((grant) => (
            <ConfigRow
              key={grantKey(grant)}
              cells={[
                grant.principalKind,
                grant.subjectId,
                grant.permission,
                <Button
                  key="revoke"
                  label={`Revoke ${grant.permission} from ${grant.subjectId}`}
                  variant="ghost"
                  isDisabled={action.pending && revoking !== grantKey(grant)}
                  isLoading={action.pending && revoking === grantKey(grant)}
                  aria-haspopup="dialog"
                  onClick={() => confirmRevoke(grant)}
                >
                  Revoke
                </Button>,
              ]}
            />
          ))}
        </ConfigTable>
      )}
      {confirmation.element}
      {action.result?.ok && <output>Grant revoked.</output>}
      {action.result && !action.result.ok && <Problem reason={action.result.reason} />}
      <Heading level={3}>Allow a grant</Heading>
      <ChangeForm
        label="Allow grant"
        success="Grant allowed."
        onSuccess={refresh}
        blocked={action.pending}
        change={(form) => ({
          operation: "grant",
          namespace,
          allowed: true,
          grant: {
            principalKind,
            subjectId: field(form, "subjectId"),
            permission: field(form, "permission"),
          },
        })}
      >
        <Selector
          label="Principal kind"
          options={kinds}
          value={principalKind}
          onChange={(value) => setKind(value === "workload" ? "workload" : "user")}
        />
        <Field label="Subject ID" name="subjectId" />
        <Field label="Permission" name="permission" />
      </ChangeForm>
    </section>
  );
}

function grantKey({ principalKind, subjectId, permission }: Grant) {
  return JSON.stringify([principalKind, subjectId, permission]);
}

function ChangeForm({
  children,
  label,
  success,
  blocked,
  change,
  onSuccess,
}: {
  children: ReactNode;
  label: string;
  success: string;
  blocked?: boolean;
  change: (form: FormData) => ConfigChange;
  onSuccess?: () => void;
}) {
  const [error, setError] = useState("");
  const action = useGatewayAction<null>();
  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (blocked || action.pending) return;
    const data = change(new FormData(event.currentTarget));
    const parsed = configureInput.safeParse(data);
    if (!parsed.success) {
      const issue = parsed.error.issues[0];
      const key = issue.path.at(-1);
      setError(
        key === "inputSchema" || key === "outputSchema"
          ? `${key === "inputSchema" ? "Input" : "Output"} schema: ${issue.message}`
          : "Check the required fields. IDs, revisions, and permissions use letters, numbers, dots, underscores, or hyphens.",
      );
      return;
    }
    setError("");
    const result = await action.send(() => writeGateway({ data }));
    if (result?.ok) onSuccess?.();
  }
  return (
    <form onSubmit={submit} {...stylex.props(styles.form)}>
      {children}
      <section {...stylex.props(styles.row)}>
        <Button
          type="submit"
          label={label}
          variant="primary"
          isLoading={action.pending}
          isDisabled={blocked}
        />
      </section>
      {error && (
        <p role="alert" {...stylex.props(styles.error)}>
          {error}
        </p>
      )}
      {!error && action.result?.ok && <output>{success}</output>}
      {!error && action.result && !action.result.ok && <Problem reason={action.result.reason} />}
    </form>
  );
}

export function Field({
  label,
  name,
  type,
  optional,
  disabled,
}: {
  label: string;
  name: string;
  type?: "url";
  optional?: boolean;
  disabled?: boolean;
}) {
  const [value, setValue] = useState("");
  return (
    <TextInput
      label={label}
      htmlName={name}
      value={value}
      onChange={setValue}
      type={type}
      isRequired={!optional}
      isOptional={optional}
      isDisabled={disabled}
    />
  );
}

function SchemaField({ label, name }: { label: string; name: string }) {
  const [value, setValue] = useState(schemaDefault);
  return (
    <TextArea
      label={label}
      htmlName={name}
      value={value}
      onChange={setValue}
      isRequired
      hasSpellCheck={false}
      htmlMaxLength={maxJsonLength}
    />
  );
}

export function field(form: FormData, name: string) {
  const value = form.get(name);
  return typeof value === "string" ? value : "";
}

export function ConfigTable({
  label,
  columns,
  children,
}: {
  label: string;
  columns: string[];
  children: ReactNode;
}) {
  return (
    // oxlint-disable-next-line jsx-a11y/no-noninteractive-tabindex -- Allow keyboard scrolling on narrow screens.
    <section aria-label={label} tabIndex={0} {...stylex.props(styles.tableRegion)}>
      <table aria-label={label} {...stylex.props(styles.table)}>
        <thead>
          <tr>
            {columns.map((column) => (
              <th scope="col" key={column} {...stylex.props(styles.cell)}>
                {column}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </section>
  );
}

export function ConfigRow({ cells }: { cells: ReactNode[] }) {
  return (
    <tr>
      {cells.map((cell, index) => (
        <td key={index} {...stylex.props(styles.cell)}>
          {cell}
        </td>
      ))}
    </tr>
  );
}
