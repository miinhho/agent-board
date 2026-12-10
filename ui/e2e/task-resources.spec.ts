import {
  consolePath,
  expect,
  fixtureImage,
  heading,
  link,
  namespace,
  owner,
  signIn,
  test,
  text,
  unique,
} from "./console";

test(
  "Execution: open a Task's exact configured Sandbox and Inbox subscription",
  {
    annotation: {
      type: "fixture limit",
      description: "The Sandbox provider is a loopback fixture; this checks the recorded binding.",
    },
  },
  async ({ page, consoleURL, operator }) => {
    const decoy = await operator.workspaces.create({
      operationId: unique("task-sandbox-decoy"),
      image: fixtureImage,
    });
    const workspace = await operator.workspaces.create({
      operationId: unique("task-sandbox"),
      image: fixtureImage,
    });
    const subscriptionId = unique("task-subscription");
    await operator.inbox.registerSubscription(unique("task-topic"), subscriptionId, "sdk-worker");
    const argv = ["inspect-configured-resources"];
    const manual = await operator.execution.tasks.create(unique("manual-task"), {
      workspaceId: decoy.id,
      argv,
      schedule: { kind: "manual" },
    });
    const task = await operator.execution.tasks.create(unique("event-task"), {
      workspaceId: workspace.id,
      argv,
      schedule: { kind: "event" },
      signalSubscriptionId: subscriptionId,
      signalPublisher: { subjectId: owner, kind: "user" },
    });

    await signIn(page, consoleURL);
    const taskDetail = page.getByRole("region", { name: "Task", exact: true });
    await page.goto(consolePath(consoleURL, "/", { task: manual.id }));
    await expect(text(taskDetail, manual.id)).toBeVisible();
    await expect(link(taskDetail, decoy.id)).toBeVisible();
    await expect(taskDetail.locator('a[href^="/inbox"]')).toHaveCount(0);

    const taskURL = consolePath(consoleURL, "/", { task: task.id });
    await page.goto(taskURL);
    await expect(text(taskDetail, task.id)).toBeVisible();
    await link(taskDetail, workspace.id).press("Enter");
    await expect(page).toHaveURL(
      (url) =>
        url.pathname === "/sandbox" &&
        url.searchParams.get("namespace") === namespace &&
        url.searchParams.get("workspace") === workspace.id,
    );
    const sandbox = page.getByRole("region", { name: "Sandbox details", exact: true });
    await expect(heading(sandbox, workspace.id)).toBeVisible();
    await expect(
      text(sandbox.getByRole("region", { name: "Recorded binding" }), fixtureImage),
    ).toBeVisible();
    await link(sandbox.getByRole("region", { name: "Task reference scan" }), task.id).press(
      "Enter",
    );
    await expect(page).toHaveURL(taskURL);
    await expect(text(taskDetail, task.id)).toBeVisible();

    await link(taskDetail, subscriptionId).press("Enter");
    await expect(page).toHaveURL(
      (url) =>
        url.pathname === "/inbox" &&
        url.searchParams.get("namespace") === namespace &&
        url.searchParams.get("subscriptionId") === subscriptionId,
    );
    const deliveries = page.getByRole("region", { name: "Deliveries", exact: true });
    await expect(text(deliveries, `Subscription: ${subscriptionId}`)).toBeVisible();
    await expect(text(deliveries, "No deliveries for this subscription.")).toBeVisible();
    await page.goBack();
    await expect(page).toHaveURL(taskURL);
    await expect(text(taskDetail, task.id)).toBeVisible();
  },
);
