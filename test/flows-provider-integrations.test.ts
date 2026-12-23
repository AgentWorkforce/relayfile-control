import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test, { type TestContext } from "node:test";
import { httpFlowProviderClient } from "../src/flows/broker.ts";
import { flowsDatabase } from "../src/flows/database.ts";
import {
  parseAnswer,
  FlowProviderIntegrations,
} from "../src/flows/provider-integrations.ts";
import { upsertBinding } from "../src/bindings/store.ts";
import { Consumer } from "../src/consumer/consumer.ts";
import { RelayfileClient } from "../src/relayfile/client.ts";
import {
  fakeRelayfile,
  listen,
  fixtureConfig,
  sign,
  FIXTURE,
} from "./support/harness.ts";
import {
  ENCRYPTION_KEYRING,
  seedTenant,
  startControlPlane,
  openQueue,
} from "./support/flows.ts";

const SOURCE = "export default async function flow() { return 'fixture'; }";
const REPOSITORY = {
  host: "github",
  owner: "example",
  repo: "project",
  baseBranch: "main",
  baseSha: "a".repeat(40),
  branch: "relayflow/test",
};
const QUESTION = {
  waitId: "human-1",
  question: "Approve <private> work?",
  to: "slack:@U0APPROVER",
};

async function setup(t: TestContext, scopedSlackIngress = false) {
  const cp = await startControlPlane({
    runtimeEnvironment: async () => ({
      env: {
        GITHUB_TOKEN: "fixture-broad-token",
        WORKFORCE_INTEGRATION_GITLAB_TOKEN: "fixture-broad-gitlab",
        KEEP_ME: "business-setting",
      },
      secretEnvNames: ["GITHUB_TOKEN", "WORKFORCE_INTEGRATION_GITLAB_TOKEN"],
      skipped: [],
      integrationErrors: [],
    }),
  });
  t.after(() => cp.stop());
  const tenant = await seedTenant(cp);
  const connectionId = randomUUID();
  const calls: Array<{ action: string; body: Record<string, any> }> = [];
  let roleActive = true;
  let wrongBinding = false;
  let postUncertain = false;
  let resolveRefused = false;
  let invalidCredential = false;
  let invalidGitlabResponse = false;
  let posts = 0;
  const target = {
    connectionId,
    authorizationRevision: "0",
    teamId: "T0FIXTURE",
    channel: "D0APPROVER",
    dm: true,
    userId: "U0APPROVER",
  };
  const client = httpFlowProviderClient({
    baseUrl: "https://identity.test",
    secret: "fixture-service-secret",
    fetchImpl: async (url, init) => {
      assert.equal(
        new Headers(init?.headers).get("authorization"),
        "Bearer fixture-service-secret",
      );
      assert.equal(init?.method, "POST");
      const action = new URL(String(url)).pathname.split("/credentials/")[1]!;
      const body = JSON.parse(String(init?.body));
      calls.push({ action, body });
      if (!roleActive && action === "membership")
        return Response.json(
          { error: "flow_repository_forbidden", message: "Forbidden" },
          { status: 403 },
        );
      if (action === "membership")
        return Response.json({
          role: "member",
          organizationId: tenant.organizationId,
        });
      if (action === "repository/admit")
        return Response.json({
          ...body,
          repositoryId: 7,
          connectionId,
          authorizationRevision: "0",
          ...(wrongBinding ? { workspaceId: tenant.otherWorkspaceId } : {}),
        });
      if (action === "repository/credential")
        return Response.json(
          invalidCredential
            ? {
                host: "gitlab",
                repositoryId: 7,
                proxy: true,
                token: "fixture-broad-token",
              }
            : body.grant.repository.host === "gitlab"
              ? { host: "gitlab", repositoryId: 7, proxy: true }
              : {
                  host: "github",
                  repositoryId: 7,
                  token: "fixture-scoped-provider-token",
                  expiresAt: new Date(Date.now() + 3600_000).toISOString(),
                },
        );
      if (action === "repository/gitlab")
        return Response.json(
          invalidGitlabResponse
            ? { status: "bad" }
            : {
                status: 200,
                contentType: "application/octet-stream",
                body: Buffer.from("fixture-pack").toString("base64"),
              },
        );
      if (action === "slack/workspace")
        return Response.json({
          workspaceId: tenant.workspaceId,
          organizationId: tenant.organizationId,
          ...target,
        });
      if (action === "slack")
        assert.match(
          body.userId,
          /^[a-f0-9-]{36}$/,
          "The Slack recipient must not overwrite the canonical acting user",
        );
      if (action === "slack" && body.action === "resolve")
        return resolveRefused
          ? Response.json(
              { error: "slack_user_not_found", message: "User unavailable" },
              { status: 404 },
            )
          : Response.json(
              body.channelName
                ? {
                    connectionId,
                    authorizationRevision: "0",
                    teamId: target.teamId,
                    channel: "C0APPROVAL",
                    dm: false,
                  }
                : target,
            );
      if (action === "slack" && body.action === "human")
        return body.user === "U0BOTUSER"
          ? Response.json(
              { error: "slack_user_not_found", message: "Bot account" },
              { status: 404 },
            )
          : Response.json({
              human: true,
              userId: body.user,
              connectionId,
              authorizationRevision: "0",
              teamId: target.teamId,
            });
      if (action === "slack" && body.action === "post") {
        posts++;
        assert.match(body.text, /&lt;private&gt;/);
        assert.ok(body.messageId);
        if (postUncertain)
          return Response.json(
            { error: "provider_unavailable" },
            { status: 503 },
          );
        return Response.json({
          connectionId,
          authorizationRevision: "0",
          teamId: target.teamId,
          channel: body.channel,
          ts: `1700000000.${String(99 + posts).padStart(6, "0")}`,
        });
      }
      if (action === "slack" && body.action === "lookup")
        return Response.json({
          connectionId,
          authorizationRevision: "0",
          teamId: target.teamId,
          channel: body.channel,
          ts: "1700000000.000100",
        });
      throw new Error(`Unexpected fixture action ${action}`);
    },
  });
  const integrations = new FlowProviderIntegrations(
    flowsDatabase(cp.database),
    ENCRYPTION_KEYRING,
    client,
    60_000,
    scopedSlackIngress,
  );
  cp.flows.providerIntegrations = integrations;
  const enrollment = await cp.api("/api/v1/workers/enrollment-tokens", {
    method: "POST",
    token: tenant.ownerToken,
    body: { name: "hosted" },
  });
  const registered = await cp.api("/api/v1/workers/register", {
    method: "POST",
    body: {
      name: "hosted",
      enrollmentToken: enrollment.body.token,
      hostInfo: { flowRuntimeV2: true },
    },
  });
  assert.equal(registered.status, 200);
  const { workerId, workerToken } = registered.body;
  const worker = (await cp.flows.authenticateWorker(workerId, workerToken))!;
  async function create(repository: boolean | "gitlab" = false) {
    return cp.api("/api/v1/workflows/run", {
      method: "POST",
      token: tenant.memberToken,
      body: {
        workflow: SOURCE,
        fileType: "ts",
        relayflowVersion: "v2",
        ...(repository
          ? {
              repositoryGrant: {
                ...REPOSITORY,
                ...(repository === "gitlab" ? { host: "gitlab" } : {}),
              },
            }
          : {}),
      },
    });
  }
  async function park(to = QUESTION.to) {
    const created = await create();
    assert.equal(created.status, 201);
    const assignment = await cp.flows.claimNext(worker);
    assert.ok(assignment);
    const payload = JSON.parse(assignment.workflowRef.value);
    assert.equal(payload.hostedRuntime.stateRunId, created.body.runId);
    const finished = await cp.api(
      `/api/v1/workers/${workerId}/assignments/${created.body.runId}/status`,
      {
        method: "POST",
        token: workerToken,
        body: {
          phase: "completed",
          result: {
            completionReason: "needs_human",
            engineRunId: "engine-fixture",
            humanWait: { ...QUESTION, to },
          },
        },
      },
    );
    assert.equal(finished.status, 200);
    assert.equal(finished.body.status, "failed");
    return created.body.runId as string;
  }
  const event = (user = target.userId, thread = false) => ({
    workspaceId: tenant.workspaceId,
    connectionId,
    payload: {
      team_id: target.teamId,
      event: {
        type: "message",
        channel: target.channel,
        user,
        text: "yes",
        ts: "1700000001.000100",
        ...(thread ? { thread_ts: "1700000000.000100" } : {}),
      },
    },
  });
  return {
    ...cp,
    tenant,
    calls,
    integrations,
    client,
    worker,
    workerId,
    workerToken,
    create,
    park,
    event,
    setRevoked: () => {
      roleActive = false;
    },
    setWrongBinding: () => {
      wrongBinding = true;
    },
    setUncertain: () => {
      postUncertain = true;
    },
    setResolveRefused: (value: boolean) => {
      resolveRefused = value;
    },
    posts: () => posts,
    setInvalidGitlabResponse: () => {
      invalidGitlabResponse = true;
    },
    setInvalidCredential: () => {
      invalidCredential = true;
    },
  };
}

test("member repository admission and per-run credentials use the HTTP broker and never expose a workspace token", async (t) => {
  const cp = await setup(t);
  const created = await cp.create(true);
  assert.equal(created.status, 201);
  const assignment = await cp.flows.claimNext(cp.worker);
  assert.ok(assignment);
  const payload = JSON.parse(assignment.workflowRef.value);
  assert.equal(payload.repository.runId, created.body.runId);
  assert.equal(payload.repository.repositoryId, 7);
  assert.match(payload.providerCredential.token, /^sh_fp_/);
  assert.doesNotMatch(
    assignment.workflowRef.value,
    /fixture-scoped-provider-token/,
  );
  assert.doesNotMatch(
    assignment.workflowRef.value,
    /fixture-broad-token|fixture-broad-gitlab/,
  );
  assert.equal(payload.envSecrets.KEEP_ME, "business-setting");
  for (const phase of ["refresh", "refresh"]) {
    const credential = await cp.api(payload.providerCredential.credentialPath, {
      method: "POST",
      token: payload.providerCredential.token,
      body: { phase },
    });
    assert.equal(credential.status, 200);
    assert.equal(credential.body.token, "fixture-scoped-provider-token");
  }
  assert.equal(
    (
      await cp.api(payload.providerCredential.credentialPath, {
        method: "POST",
        token: "sh_fp_wrong",
        body: { phase: "launch" },
      })
    ).status,
    401,
  );
  assert.deepEqual(
    cp.calls
      .filter((c) => c.action === "repository/credential")
      .map((c) => c.body.phase),
    ["launch", "refresh"],
  );
});

test("a mismatched repository admission response is refused before persisting a run", async (t) => {
  const cp = await setup(t);
  cp.setWrongBinding();
  assert.equal((await cp.create(true)).status, 502);
  assert.equal(
    (await cp.database.query("SELECT id FROM selfhost_workflow_runs")).rows
      .length,
    0,
  );
});

test("the provider seam cannot return a broad credential through a GitLab proxy response", async (t) => {
  const cp = await setup(t);
  const created = await cp.create("gitlab");
  assert.equal(created.status, 201);
  const assignment = await cp.flows.claimNext(cp.worker);
  assert.ok(assignment);
  const payload = JSON.parse(assignment.workflowRef.value);
  cp.setInvalidCredential();
  const response = await cp.api(payload.providerCredential.credentialPath, {
    method: "POST",
    token: payload.providerCredential.token,
    body: { phase: "launch" },
  });
  assert.equal(response.status, 502);
  assert.doesNotMatch(response.text, /fixture-broad-token/);
});

test("a delivered DM accepts only its human and queues exactly one journal-bound resume", async (t) => {
  const cp = await setup(t);
  const runId = await cp.park();
  await cp.integrations.drain();
  assert.equal(cp.posts(), 1);
  assert.equal(
    await cp.integrations.ingestSlack(cp.event("U0OTHERUSER")),
    false,
  );
  assert.equal(await cp.integrations.ingestSlack(cp.event()), true);
  assert.equal(await cp.integrations.ingestSlack(cp.event()), false);
  const rows = (
    await cp.database.query<{
      id: string;
      runtime_state: any;
      requested_worker_id: string;
    }>(
      "SELECT id,runtime_state,requested_worker_id FROM selfhost_workflow_runs WHERE resumed_from_run_id=$1",
      [runId],
    )
  ).rows;
  assert.equal(rows.length, 1);
  assert.equal(rows[0]!.requested_worker_id, cp.workerId);
  assert.equal(rows[0]!.runtime_state.stateRunId, runId);
  assert.equal(rows[0]!.runtime_state.engineRunId, "engine-fixture");
  assert.deepEqual(rows[0]!.runtime_state.answer, {
    waitId: "human-1",
    answer: true,
    answeredBy: "slack:U0APPROVER",
    sourceTs: "1700000001.000100",
  });
  const resumed = await cp.flows.claimNext(cp.worker);
  assert.ok(resumed);
  assert.equal(resumed.runId, rows[0]!.id);
});

test("an ambiguous Slack post reconciles its message id and never posts the question twice", async (t) => {
  const cp = await setup(t);
  const runId = await cp.park();
  cp.setUncertain();
  await cp.integrations.drain();
  assert.equal(cp.posts(), 1);
  const wait = (
    await cp.database.query<{ status: string }>(
      "SELECT status FROM selfhost_flow_human_waits WHERE run_id=$1",
      [runId],
    )
  ).rows[0]!;
  assert.equal(wait.status, "ambiguous");
  await assert.rejects(
    cp.integrations.ingestSlack(cp.event()),
    /approval_delivery_pending/,
  );
  assert.equal(
    (
      await cp.api(`/api/v1/workflows/runs/${runId}/human/retry-delivery`, {
        method: "POST",
        token: cp.tenant.memberToken,
      })
    ).status,
    409,
  );
  await cp.database.query(
    "UPDATE selfhost_flow_human_waits SET claim_until=NULL WHERE run_id=$1",
    [runId],
  );
  await cp.integrations.drain();
  assert.equal(cp.posts(), 1);
  assert.equal(
    (
      await cp.database.query<{ status: string }>(
        "SELECT status FROM selfhost_flow_human_waits WHERE run_id=$1",
        [runId],
      )
    ).rows[0]!.status,
    "delivered",
  );
});

test("scoped Slack ingress refuses new approval questions and retries before posting", async t => {
  const cp = await setup(t, true);
  for (const recipient of [undefined, "slack:#approvals"]) {
    const runId = await cp.park(recipient);
    await cp.integrations.drain();
    const run = await cp.api(`/api/v1/workflows/runs/${runId}`, { token: cp.tenant.memberToken });
    assert.equal(run.body.result.humanWait.deliveryStatus, "failed");
    assert.equal(run.body.result.humanWait.deliveryError, "slack_approval_ingress_restricted");
    assert.match(run.body.summary, /approval delivery is disabled/);
    const retry = await cp.api(`/api/v1/workflows/runs/${runId}/human/retry-delivery`, {
      method: "POST", token: cp.tenant.memberToken,
    });
    assert.equal(retry.status, 409);
  }
  await cp.integrations.drain();
  assert.equal(cp.posts(), 0);
});

test("a permanent pre-post failure is visible and only an authorized retry queues delivery", async (t) => {
  const cp = await setup(t);
  const runId = await cp.park();
  cp.setResolveRefused(true);
  await cp.integrations.drain();
  let run = await cp.api(`/api/v1/workflows/runs/${runId}`, {
    token: cp.tenant.memberToken,
  });
  assert.equal(run.body.result.humanWait.deliveryStatus, "failed");
  assert.equal(run.body.result.humanWait.deliveryError, "slack_user_not_found");
  assert.match(run.body.summary, /could not be delivered/);
  assert.doesNotMatch(run.body.summary, /private|flows answer|--data-dir/);
  assert.equal(cp.posts(), 0);
  assert.equal(
    (
      await cp.api(`/api/v1/workflows/runs/${runId}/human/retry-delivery`, {
        method: "POST",
        token: cp.tenant.otherOwnerToken,
      })
    ).status,
    404,
  );
  cp.setResolveRefused(false);
  assert.equal(
    (
      await cp.api(`/api/v1/workflows/runs/${runId}/human/retry-delivery`, {
        method: "POST",
        token: cp.tenant.memberToken,
      })
    ).status,
    202,
  );
  await cp.integrations.drain();
  assert.equal(cp.posts(), 1);
  run = await cp.api(`/api/v1/workflows/runs/${runId}`, {
    token: cp.tenant.memberToken,
  });
  assert.equal(run.body.result.humanWait.deliveryStatus, "delivered");
  assert.equal(run.body.result.humanWait.deliveryError, null);
  assert.match(run.body.summary, /Waiting for your answer in Slack/);
});

test("membership removal refuses a human answer and assignment delivery", async (t) => {
  const cp = await setup(t);
  const runId = await cp.park();
  await cp.integrations.drain();
  cp.setRevoked();
  assert.equal(await cp.integrations.ingestSlack(cp.event()), false);
  assert.equal(
    (
      await cp.database.query(
        "SELECT id FROM selfhost_workflow_runs WHERE resumed_from_run_id=$1",
        [runId],
      )
    ).rows.length,
    0,
  );
  const created = await cp.create();
  assert.equal(created.status, 201);
  assert.equal(await cp.flows.claimNext(cp.worker), null);
  const failed = await cp.api(`/api/v1/workflows/runs/${created.body.runId}`, {
    token: cp.tenant.memberToken,
  });
  assert.equal(failed.body.status, "failed");
});

test("GitLab requests cannot bypass the first launch pin check through the raw git proxy", async (t) => {
  const cp = await setup(t);
  const created = await cp.create("gitlab");
  assert.equal(created.status, 201);
  const assignment = await cp.flows.claimNext(cp.worker);
  assert.ok(assignment);
  const payload = JSON.parse(assignment.workflowRef.value);
  const challenge = await cp.api(
    `${payload.providerCredential.gitlabPath}/info/refs?service=git-upload-pack`,
  );
  assert.equal(challenge.status, 401);
  assert.match(challenge.headers.get("www-authenticate") ?? "", /^Basic /);
  const response = await cp.api(
    `${payload.providerCredential.gitlabPath}/info/refs?service=git-upload-pack`,
    {
      headers: {
        authorization: `Basic ${Buffer.from(`oauth2:${payload.providerCredential.token}`).toString("base64")}`,
      },
    },
  );
  assert.equal(response.status, 200);
  assert.deepEqual(
    cp.calls
      .filter((c) => c.action.startsWith("repository/"))
      .map((c) => [c.action, c.body.phase]),
    [
      ["repository/admit", undefined],
      ["repository/credential", "launch"],
      ["repository/gitlab", undefined],
    ],
  );
});

test("cancelling a parked run prevents delivery and a later answer cannot resume it", async (t) => {
  const cp = await setup(t);
  const runId = await cp.park();
  assert.equal(
    (
      await cp.api(`/api/v1/workflows/runs/${runId}/cancel`, {
        method: "POST",
        token: cp.tenant.memberToken,
      })
    ).status,
    200,
  );
  await cp.integrations.drain();
  assert.equal(cp.posts(), 0);
  assert.equal(await cp.integrations.ingestSlack(cp.event()), false);
  assert.equal(
    (
      await cp.database.query(
        "SELECT id FROM selfhost_workflow_runs WHERE resumed_from_run_id=$1",
        [runId],
      )
    ).rows.length,
    0,
  );
});

test("an old outstanding approval thread stays answerable after twenty newer questions", async (t) => {
  const cp = await setup(t);
  const ids: string[] = [];
  for (let n = 0; n < 21; n++) ids.push(await cp.park());
  await cp.integrations.drain();
  await cp.integrations.drain();
  await cp.integrations.drain();
  assert.equal(cp.posts(), 21);
  assert.equal(
    await cp.integrations.ingestSlack(cp.event("U0APPROVER", true)),
    true,
  );
  assert.equal(
    (
      await cp.database.query(
        "SELECT id FROM selfhost_workflow_runs WHERE resumed_from_run_id=$1",
        [ids[0]],
      )
    ).rows.length,
    1,
  );
});

test("a channel reaction needs canonical proof that the reacting account is human", async (t) => {
  const cp = await setup(t);
  const runId = await cp.park("slack:#approvals");
  await cp.integrations.drain();
  const event = (user: string) => ({
    workspaceId: cp.tenant.workspaceId,
    connectionId: cp.event().connectionId,
    payload: {
      team_id: "T0FIXTURE",
      event: {
        type: "reaction_added",
        user,
        reaction: "white_check_mark",
        item: {
          type: "message",
          channel: "C0APPROVAL",
          ts: "1700000000.000100",
        },
      },
    },
  });
  assert.equal(await cp.integrations.ingestSlack(event("U0BOTUSER")), false);
  assert.equal(
    (
      await cp.database.query(
        "SELECT id FROM selfhost_workflow_runs WHERE resumed_from_run_id=$1",
        [runId],
      )
    ).rows.length,
    0,
  );
  assert.equal(await cp.integrations.ingestSlack(event("U0APPROVER")), true);
});

test("an answer for a revoked worker is recorded as blocked and does not poison Slack projection", async (t) => {
  const cp = await setup(t);
  const runId = await cp.park();
  await cp.integrations.drain();
  assert.equal(
    (
      await cp.api(`/api/v1/workers/${cp.workerId}`, {
        method: "DELETE",
        token: cp.tenant.ownerToken,
      })
    ).status,
    200,
  );
  assert.equal(await cp.integrations.ingestSlack(cp.event()), true);
  const run = await cp.api(`/api/v1/workflows/runs/${runId}`, {
    token: cp.tenant.memberToken,
  });
  assert.equal(run.body.result.humanAnswer.resume.status, "blocked");
  assert.match(run.body.summary, /original worker is unavailable/);
  assert.equal(
    (
      await cp.database.query(
        "SELECT id FROM selfhost_workflow_runs WHERE resumed_from_run_id=$1",
        [runId],
      )
    ).rows.length,
    0,
  );
});

test("an enrolled worker can advertise its upgraded runtime without re-enrollment", async (t) => {
  const cp = await setup(t);
  await cp.database.query(
    'UPDATE selfhost_workers SET host_info=\'{"flowRuntimeV2":"true"}\' WHERE id=$1',
    [cp.workerId],
  );
  assert.equal((await cp.create()).status, 201);
  assert.equal(await cp.flows.claimNext(cp.worker), null);
  assert.equal(
    (
      await cp.api(`/api/v1/workers/${cp.workerId}/heartbeat`, {
        method: "POST",
        token: cp.workerToken,
        headers: { "x-agent-relay-flow-runtime": "v2" },
      })
    ).status,
    200,
  );
  assert.ok(await cp.flows.claimNext(cp.worker));
  assert.equal((await cp.flows.unackedAssignments(cp.workerId)).length, 1);
  await cp.api(`/api/v1/workers/${cp.workerId}/heartbeat`, {
    method: "POST",
    token: cp.workerToken,
  });
  assert.equal((await cp.flows.unackedAssignments(cp.workerId)).length, 0);
});

test("the .github repository name is accepted but dot path segments are refused", async (t) => {
  const cp = await setup(t);
  const run = (name: string) =>
    cp.api("/api/v1/workflows/run", {
      method: "POST",
      token: cp.tenant.memberToken,
      body: {
        workflow: SOURCE,
        fileType: "ts",
        repositoryGrant: { ...REPOSITORY, repo: name },
      },
    });
  assert.equal((await run(".github")).status, 201);
  for (const name of [".", "..", "../other"])
    assert.equal((await run(name)).status, 400);
});

test("signed Slack ingress reaches the durable answer consumer before Relayfile projection", async (t) => {
  const cp = await setup(t);
  const runId = await cp.park();
  cp.setUncertain();
  await cp.integrations.drain();
  const event = cp.event();
  const raw = JSON.stringify({
    type: "event_callback",
    event_id: "EvFixtureAnswer",
    ...event.payload,
  });
  await upsertBinding(cp.database, {
    workspaceId: "rw_fixture",
    provider: "slack",
    connectionId: event.connectionId,
    nativeIds: { team_id: event.payload.team_id },
  });
  assert.equal(
    (
      await cp.app.post(
        "/api/v1/webhooks/slack",
        raw,
        sign.slack(raw, undefined, "wrong-fixture-secret"),
      )
    ).status,
    401,
  );
  assert.equal(
    (await cp.app.post("/api/v1/webhooks/slack", raw, sign.slack(raw))).status,
    202,
  );
  const fake = await fakeRelayfile({});
  t.after(() => fake.close());
  const consumer = new Consumer({
    db: cp.database,
    config: fixtureConfig({ RELAYFILE_BASE_URL: fake.url }),
    logger: cp.app.logger,
    metrics: cp.app.app.metrics,
    entitlement: cp.app.entitlement,
    cooldowns: cp.app.app.cooldowns,
    relayfile: new RelayfileClient({ hmacSecret: FIXTURE.relayHmac }),
    onSlackEvent: async (input) => {
      assert.equal(input.workspaceId, "rw_fixture");
      await cp.integrations.ingestSlack(input);
    },
  });
  await consumer.drain();
  assert.equal(fake.requests.length, 0); // The answer remains durable until question reconciliation.
  await cp.database.query(
    "UPDATE selfhost_flow_human_waits SET claim_until=NULL WHERE run_id=$1",
    [runId],
  );
  await cp.integrations.drain();
  await cp.database.query(
    "UPDATE webhook_envelopes SET visible_at=now() WHERE state='queued'",
  );
  await consumer.drain();
  assert.equal(fake.requests.length, 1);
  assert.equal(
    (
      await cp.database.query(
        "SELECT id FROM selfhost_workflow_runs WHERE resumed_from_run_id=$1",
        [runId],
      )
    ).rows.length,
    1,
  );
  assert.equal(
    (await cp.app.post("/api/v1/webhooks/slack", raw, sign.slack(raw))).status,
    200,
  );
  await consumer.drain();
  assert.equal(fake.requests.length, 1);
});

test("qualified approval text does not authorize continuation", () => {
  assert.equal(parseAnswer("yes if tests pass"), undefined);
  assert.equal(parseAnswer("yes, but wait"), undefined);
  assert.equal(parseAnswer("<@U0APPROVER> Yes!"), true);
  assert.equal(parseAnswer("no."), false);
});

test("one Slack DM event cannot approve a second question delivered after replay", async (t) => {
  const cp = await setup(t);
  const first = await cp.park();
  await cp.integrations.drain();
  const second = await cp.park(); // Pending delivery must not consume the first answer.
  const event = cp.event();
  assert.equal(await cp.integrations.ingestSlack(event), true);
  await cp.integrations.drain();
  assert.equal(await cp.integrations.ingestSlack(event), false);
  assert.equal(
    (
      await cp.database.query(
        "SELECT count(*)::int AS n FROM selfhost_workflow_runs WHERE resumed_from_run_id=$1",
        [first],
      )
    ).rows[0]?.n,
    1,
  );
  assert.equal(
    (
      await cp.database.query(
        "SELECT count(*)::int AS n FROM selfhost_workflow_runs WHERE resumed_from_run_id=$1",
        [second],
      )
    ).rows[0]?.n,
    0,
  );
});

test("unsupported versions and legacy resume mixed with hosted grants are refused", async (t) => {
  const cp = await setup(t);
  const headers = { "x-workspace-id": cp.tenant.workspaceId };
  for (const body of [
    { relayflowVersion: "v3" },
    { resume: randomUUID(), relayflowVersion: "v2" },
    { resume: randomUUID(), repositoryGrant: REPOSITORY },
  ]) {
    const result = await cp.api("/api/v1/workflows/run", {
      method: "POST",
      headers,
      token: cp.tenant.memberToken,
      body: { workflow: SOURCE, fileType: "ts", ...body },
    });
    assert.equal(result.status, 400);
  }
});

test("competing approval drainers share one durable posting lease", async (t) => {
  const cp = await setup(t);
  await cp.park();
  const other = new FlowProviderIntegrations(
    flowsDatabase(cp.database),
    ENCRYPTION_KEYRING,
    cp.client,
    60_000,
  );
  await Promise.all([cp.integrations.drain(), other.drain()]);
  assert.equal(cp.posts(), 1);
});

test("invalid GitLab broker bytes are gateway errors and invalid cancellation IDs are client errors", async (t) => {
  const cp = await setup(t);
  const created = await cp.create("gitlab");
  assert.equal(created.status, 201);
  const assignment = await cp.flows.claimNext(cp.worker);
  assert.ok(assignment);
  const payload = JSON.parse(assignment.workflowRef.value);
  cp.setInvalidGitlabResponse();
  const result = await cp.api(
    `${payload.providerCredential.gitlabPath}/info/refs?service=git-upload-pack`,
    { token: payload.providerCredential.token },
  );
  assert.equal(result.status, 502);
  const cancelled = await cp.api("/api/v1/workflows/runs/not-a-uuid/cancel", {
    method: "POST",
    token: cp.tenant.memberToken,
  });
  assert.equal(cancelled.status, 400);
});

test("an approval event cannot name a wait absent from its run", async (t) => {
  const cp = await setup(t);
  const runId = await cp.park();
  await assert.rejects(
    cp.database.query(
      "INSERT INTO selfhost_flow_approval_events(workspace_id,event_id,run_id,wait_id) VALUES($1,$2,$3,'human-999')",
      [cp.tenant.workspaceId, "fixture-invalid-wait", runId],
    ),
    (error: any) => error.code === "23503",
  );
  await cp.integrations.drain();
  assert.equal(await cp.integrations.ingestSlack(cp.event()), true);
});

test(
  "a queue disconnect during redelivery cannot claim new work",
  { timeout: 10000 },
  async (t) => {
    const cp = await setup(t);
    let didClose!: () => void;
    const closed = new Promise<void>((resolve) => {
      didClose = resolve;
    });
    let didFinish!: () => void;
    const finished = new Promise<void>((resolve) => {
      didFinish = resolve;
    });
    const subscribe = cp.flows.onWork.bind(cp.flows);
    cp.flows.onWork = (listener) => {
      const unsubscribe = subscribe(listener);
      return () => {
        unsubscribe();
        didFinish();
      };
    };
    const server = await listen((request, response) => {
      response.once("close", didClose);
      cp.app.app.publicHandler(request, response);
    });
    t.after(async () => {
      cp.flows.onWork = subscribe;
      await server.close();
    });
    let started!: () => void;
    const entered = new Promise<void>((resolve) => {
      started = resolve;
    });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const original = cp.flows.unackedAssignments.bind(cp.flows);
    cp.flows.unackedAssignments = async () => {
      started();
      await gate;
      return [];
    };
    let claims = 0;
    const claim = cp.flows.claimNext.bind(cp.flows);
    cp.flows.claimNext = async (worker) => {
      claims++;
      return claim(worker);
    };
    t.after(() => {
      release();
      cp.flows.unackedAssignments = original;
      cp.flows.claimNext = claim;
    });
    const response = await fetch(
      `${server.url}/api/v1/workers/${cp.workerId}/queue`,
      { headers: { authorization: `Bearer ${cp.workerToken}` } },
    );
    await entered;
    await response.body!.cancel();
    await closed; // Observe the actual server-side close, not elapsed time.
    release();
    await finished; // The queue unsubscribed after deciding not to claim.
    assert.equal(claims, 0);
  },
);

test("capability loss retires unacknowledged hosted work and releases the worker for legacy assignments", async (t) => {
  const cp = await setup(t);
  await cp.flows.touchWorker(cp.workerId, true); // The real queue refreshes liveness before claiming.
  const hosted = await cp.create();
  const assignment = await cp.flows.claimNext(cp.worker);
  assert.ok(assignment);
  await cp.api(`/api/v1/workers/${cp.workerId}/heartbeat`, {
    method: "POST",
    token: cp.workerToken,
  });
  const row = (
    await cp.database.query(
      "SELECT status,error,acked_at FROM selfhost_work_assignments WHERE run_id=$1",
      [hosted.body.runId],
    )
  ).rows[0]!;
  assert.equal(row.status, "failed");
  assert.equal(row.error, "worker-runtime-unsupported");
  assert.equal(row.acked_at, null);
  const run = await cp.flows.getRun(cp.tenant.workspaceId, hosted.body.runId);
  assert.equal(run!.status, "failed");
  assert.match(run!.summary!, /Upgrade/);
  assert.equal(
    (
      await cp.api(
        `/api/v1/workers/${cp.workerId}/assignments/${hosted.body.runId}/ack`,
        { method: "POST", token: cp.workerToken },
      )
    ).status,
    409,
  );
  assert.equal((await cp.flows.unackedAssignments(cp.workerId)).length, 0);
  const legacy = await cp.api("/api/v1/workflows/run", {
    method: "POST",
    token: cp.tenant.memberToken,
    body: { workflow: SOURCE, fileType: "ts" },
  });
  assert.equal(legacy.status, 201);
  assert.equal((await cp.flows.claimNext(cp.worker))!.runId, legacy.body.runId);
});

test("capability loss never retires an already acknowledged assignment", async (t) => {
  const cp = await setup(t);
  await cp.flows.touchWorker(cp.workerId, true); // The real queue refreshes liveness before claiming.
  const created = await cp.create();
  assert.ok(await cp.flows.claimNext(cp.worker));
  await cp.flows.ackAssignment(cp.workerId, created.body.runId);
  await cp.api(`/api/v1/workers/${cp.workerId}/heartbeat`, {
    method: "POST",
    token: cp.workerToken,
  });
  const row = (
    await cp.database.query(
      "SELECT status,error,acked_at FROM selfhost_work_assignments WHERE run_id=$1",
      [created.body.runId],
    )
  ).rows[0]!;
  assert.equal(row.status, "assigned");
  assert.ok(row.acked_at);
  assert.notEqual(row.error, "worker-runtime-unsupported");
  assert.equal(
    (await cp.flows.getRun(cp.tenant.workspaceId, created.body.runId))!.status,
    "pending",
  );
});

test(
  "deferred redelivery recovers on the same stream without repeating a delivered assignment",
  { timeout: 10000 },
  async (t) => {
    const cp = await setup(t);
    await cp.flows.touchWorker(cp.workerId, true);
    const created = await cp.create();
    assert.ok(await cp.flows.claimNext(cp.worker));
    const original = cp.flows.unackedAssignments.bind(cp.flows);
    let polls = 0;
    let fourth!: () => void;
    const observed = new Promise<void>((r) => {
      fourth = r;
    });
    cp.flows.unackedAssignments = async (id) => {
      polls++;
      if (polls === 1) return [];
      if (polls === 4) fourth();
      return original(id);
    };
    const queue = openQueue(cp.origin, cp.workerId, cp.workerToken);
    t.after(() => {
      queue.close();
      cp.flows.unackedAssignments = original;
    });
    await queue.ready;
    await queue.next("ping");
    const assigned = await queue.next("assignment");
    assert.equal(assigned.data.runId, created.body.runId);
    await observed;
    await queue.next("ping"); // Ordered SSE proves earlier polling frames have been received.
    assert.equal(
      queue.events.filter((e) => e.event === "assignment").length,
      0,
    );
    queue.close();
  },
);
