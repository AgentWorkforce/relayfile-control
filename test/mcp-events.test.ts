/**
 * MCP Events publisher (docs/mcp-events-publisher.md): signed webhook →
 * ingress → queue → publisher → an in-process relay-control that applies the
 * real endpoint's bearer check, version 2 schema and limits.
 */
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { describe, it } from "node:test";
import { exceededMcpEventDetailLimit, exceededMcpEventFieldLimit, MCP_EVENT_CATALOG_VERSION, MCP_EVENT_REGISTRY } from "@relayfile/mcp-events";
import { z } from "zod";
import { upsertBinding } from "../src/bindings/store.ts";
import { type Config, loadConfig, redactedConfig, resolveFileSecrets } from "../src/config.ts";
import { Consumer } from "../src/consumer/consumer.ts";
import { Sweeper } from "../src/consumer/sweeper.ts";
import { isUnverifiedForward, type McpProviderEvent, mcpProviderEventsFrom } from "../src/mcp-events/events.ts";
import { httpMcpEventsClient, MAX_EVENT_BYTES, PROVIDER_EVENTS_PATH, publishMcpEvent, UNKNOWN_EVENT_RETRY_MS } from "../src/mcp-events/publisher.ts";
import { archiveExhausted, replayArchive } from "../src/queue/dlq.ts";
import { RelayfileClient } from "../src/relayfile/client.ts";
import { fakeRelayfile, type FakeResponse, FIXTURE, fixtureConfig, listen, makeVisible, sign, startApp } from "./support/harness.ts";

const TOKEN = `fixture-mcp-${randomBytes(24).toString("hex")}`;

/**
 * relay-control's version 2 schema (src/mcp/chatgpt-events/provider-ingest.ts at 3fa2b627, release 0.5.69). Strict here,
 * though relay-control ignores unknown keys, so a key it would silently drop fails the test.
 */
const envelope = z.strictObject({
  version: z.literal(2),
  catalogVersion: z.string().min(1).max(128),
  name: z.string().min(1).max(128),
  provider: z.string().min(1).max(64),
  workspaceId: z.string().regex(/^[\x21-\x7e]{1,140}$/),
  sourceId: z.string().min(1).max(512),
  providerAccountId: z.string().min(1).max(256).optional(),
  occurredAt: z.iso.datetime({ offset: true }).nullable(),
  fields: z.record(z.string().regex(/^(?!(?:agent|summary|text|truncated)$)[A-Za-z][A-Za-z0-9_]{0,63}$/),
    z.union([z.string(), z.number(), z.boolean(), z.null(), z.array(z.string())])),
  summary: z.string().min(1),
  truncated: z.boolean().optional(),
  detail: z.record(z.string(), z.unknown()).optional(),
  recordRef: z.strictObject({ id: z.string().max(512).optional(), url: z.string().max(4_096).optional(), path: z.string().max(4_096).optional() }).optional(),
});

function answer(body: any): FakeResponse {
  if (!envelope.safeParse(body).success) return { status: 400, body: { error: "invalid_request" } };
  if (exceededMcpEventFieldLimit(body.fields) || exceededMcpEventDetailLimit(body.detail)) return { status: 413, body: { error: "event_too_large" } };
  const known = MCP_EVENT_REGISTRY.get(body.name);
  if (!known) return { status: 409, body: { error: "unknown_event" } };
  return known.providerId === body.provider ? { status: 202, body: { queued: 1 } } : { status: 400, body: { error: "invalid_request" } };
}

async function fakeRelayControl(respond?: (n: number) => FakeResponse | undefined) {
  const events: McpProviderEvent[] = [];
  /** Every event sent, accepted or not. */
  const sent: McpProviderEvent[] = [];
  let attempts = 0;
  const server = await listen(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(c as Buffer);
    attempts += 1;
    const reply = (r: FakeResponse) => {
      res.writeHead(r.status, { "content-type": "application/json", ...r.headers });
      res.end(JSON.stringify(r.body ?? {}));
    };
    if (req.method !== "POST" || req.url !== PROVIDER_EVENTS_PATH) return reply({ status: 404, body: { error: "not_found" } });
    if (req.headers.authorization !== `Bearer ${TOKEN}`) return reply({ status: 401, body: { error: "unauthorized" } });
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    sent.push(body);
    const scripted = respond?.(attempts);
    if (scripted) return reply(scripted);
    const result = answer(body);
    if (result.status === 202) events.push(body);
    reply(result);
  });
  return { url: server.url, events, sent, attempts: () => attempts, close: server.close };
}

async function setup(opts: { control?: (n: number) => FakeResponse | undefined; relayfile?: () => FakeResponse; token?: string; enabled?: boolean; cfg?: Partial<Record<keyof Config, string>> } = {}) {
  const control = await fakeRelayControl(opts.control);
  const files = await fakeRelayfile(opts.relayfile ? { respond: opts.relayfile } : {});
  const config = fixtureConfig({ RELAYFILE_BASE_URL: files.url, RELAYCONTROL_BASE_URL: control.url, SELFHOST_MCP_PROVIDER_EVENTS_TOKEN: TOKEN, ...opts.cfg });
  const t = await startApp({ config });
  const shared = { db: t.db, config, logger: t.logger, metrics: t.app.metrics, entitlement: t.entitlement, cooldowns: t.app.cooldowns, random: () => 0 };
  const consumer = new Consumer({ ...shared, relayfile: new RelayfileClient({ hmacSecret: FIXTURE.relayHmac, sleep: async () => undefined }), mcpEvents: opts.enabled ?? true });
  const publisher = new Consumer({ ...shared, relayfile: null, queue: "mcp-events", handler: publishMcpEvent(httpMcpEventsClient({ baseUrl: control.url, token: opts.token ?? TOKEN })) });
  await upsertBinding(t.db, { workspaceId: "rw_a", provider: "github", connectionId: "gh-a", nativeIds: { installation_id: "7" } });
  await upsertBinding(t.db, { workspaceId: "rw_a", provider: "slack", connectionId: "sl-a", nativeIds: { team_id: "T1" } });
  const rows = async (mcp: boolean) =>
    (await t.db.query<{ id: string; state: string; lane: string; attempts: number; last_outcome: any }>(
      "SELECT id, state, lane, attempts, last_outcome FROM webhook_envelopes WHERE (kind = 'mcp-event') = $1 ORDER BY id", [mcp])).rows;
  return {
    ...t, control, files, consumer, publisher, rows,
    drain: async () => { await consumer.drain(); await publisher.drain(); },
    done: async () => { await t.close(); await control.close(); await files.close(); await t.db.close(); },
  };
}
type Setup = Awaited<ReturnType<typeof setup>>;

const pull = (over: Record<string, unknown> = {}) => ({
  action: "opened", number: 5, installation: { id: 7 }, repository: { full_name: "acme/app" },
  pull_request: { number: 5, title: "Fix", updated_at: "2026-12-22T00:00:00Z" }, sender: { login: "octo" }, ...over,
});
const workflowRun = (run: Record<string, unknown> = {}, action = "completed") => ({
  action, installation: { id: 7 }, repository: { id: 42, full_name: "acme/app" }, sender: { login: "octo" }, workflow: { id: 3, name: "CI" },
  workflow_run: {
    id: 900, workflow_id: 3, run_attempt: 1, status: "completed", conclusion: "failure", head_sha: "c".repeat(40), head_branch: "feat/x",
    head_repository: { id: 42, full_name: "acme/app" }, updated_at: "2026-12-22T01:00:00Z", pull_requests: [], ...run,
  },
});
const slackBody = (event: Record<string, unknown> = {}, over: Record<string, unknown> = {}) => ({
  type: "event_callback", team_id: "T1", api_app_id: "A1", event_id: "Ev1",
  event: { type: "message", channel: "C1", channel_type: "channel", user: "U1", text: "hello", ts: "1766361600.000100", ...event }, ...over,
});

async function github(s: Setup, body: unknown, event = "pull_request", id = "d-1") {
  const raw = JSON.stringify(body);
  return s.post("/api/v1/webhooks/github", raw, { ...sign.github(raw), "x-github-event": event, "x-github-delivery": id });
}
async function slack(s: Setup, body: unknown) {
  const raw = JSON.stringify(body);
  return s.post("/api/v1/webhooks/slack", raw, sign.slack(raw));
}
async function nango(s: Setup, body: unknown, headers: Record<string, string> = {}) {
  const raw = JSON.stringify(body);
  return s.post("/api/v1/webhooks/nango", raw, { ...sign.nango(raw), ...headers });
}

describe("MCP Events publisher: signed webhook to relay-control", () => {
  it("direct GitHub: publishes the normalized event and still writes to Relayfile", async () => {
    const s = await setup();
    assert.equal((await github(s, pull())).status, 202);
    await s.drain();
    const [{ detail, ...event }] = s.control.events as [McpProviderEvent];
    assert.deepEqual(event, {
      version: 2, catalogVersion: MCP_EVENT_CATALOG_VERSION, name: "github.pull_request", provider: "github", workspaceId: "rw_a",
      sourceId: "github:d-1", providerAccountId: "7", occurredAt: "2026-12-22T00:00:00.000Z",
      fields: { repo: "acme/app", pullNumber: 5, event: "pull_request", action: "opened", actor: "octo", title: "Fix", url: null },
      summary: 'octo opened pull request acme/app#5 "Fix"',
    });
    assert.equal((detail.pullRequest as any).number, 5);
    assert.equal(s.files.requests.length, 1);
    assert.deepEqual((await s.rows(true)).map((r) => [r.state, r.lane, r.last_outcome.reason]), [["done", "mcp:rw_a", "mcp_event_published"]]);
    assert.equal(s.app.metrics.counter("mcp_events_published_total", { name: "github.pull_request" }), 1);
    await s.done();
  });

  it("direct Slack: normalizes message and app_mention, with the binding's connection id", async () => {
    const s = await setup();
    await slack(s, slackBody({ thread_ts: "1766361500.000100" }));
    await slack(s, slackBody({ type: "app_mention" }, { event_id: "Ev2" }));
    await s.drain();
    const [message, mention] = s.control.events as [McpProviderEvent, McpProviderEvent];
    assert.deepEqual(message.fields, { mention: false, connectionId: "sl-a", channel: "C1", channelName: null, messageId: "1766361600.000100", threadId: "1766361500.000100", from: "U1" });
    assert.deepEqual([message.summary, message.providerAccountId, message.occurredAt, message.detail.text], ["hello", "T1", "2025-12-22T00:00:00.000Z", "hello"]);
    assert.deepEqual([mention.fields.mention, mention.sourceId], [true, message.sourceId], "one post, one identity");
    await s.done();
  });

  it("Nango forwards: GitHub App template name, headers outside or nested, and Slack", async () => {
    const s = await setup();
    const forward = { type: "forward", from: "github-app-oauth", connectionId: "gh-a", providerConfigKey: "github" };
    await nango(s, { ...forward, payload: pull() }, { "x-github-event": "pull_request", "x-github-delivery": "n-1" });
    await nango(s, { ...forward, payload: { headers: { "X-GitHub-Event": "pull_request", "X-GitHub-Delivery": "n-2" }, body: pull() } });
    await nango(s, { ...forward, payload: pull({ action: "closed" }) }, { "x-nango-delivery-id": "nango-3" });
    await nango(s, { type: "forward", from: "slack", connectionId: "sl-a", payload: slackBody() });
    await s.drain();
    const gh = s.control.events.filter((e) => e.name === "github.pull_request");
    assert.deepEqual(gh.map((e) => e.fields.action).sort(), ["closed", "opened", "opened"]);
    const ids = gh.map((e) => e.sourceId).sort();
    assert.deepEqual(ids.filter((id) => id.includes("n-")), ["github:n-1", "github:n-2"]);
    assert.ok(ids.some((id) => /^github:[0-9a-f]{40}$/.test(id)), "no GitHub delivery id: the content is the identity, never Nango's id");
    assert.ok(gh.every((e) => e.fields.repo === "acme/app" && e.providerAccountId === "7"));
    assert.equal(s.control.events.filter((e) => e.name === "slack.message.created").length, 1);
    await s.done();
  });

  it("both ingress routes give one event the same identity", async () => {
    const s = await setup();
    await github(s, pull());
    await nango(s, { type: "forward", from: "github-app-oauth", connectionId: "gh-a", payload: pull() }, { "x-github-event": "pull_request", "x-github-delivery": "d-1" });
    await slack(s, slackBody());
    await nango(s, { type: "forward", from: "slack", connectionId: "sl-a", payload: slackBody() });
    await s.drain();
    const ids = (name: string) => s.control.events.filter((e) => e.name === name).map((e) => e.sourceId);
    for (const name of ["github.pull_request", "slack.message.created"]) {
      assert.equal(ids(name).length, 2, name);
      assert.equal(new Set(ids(name)).size, 1, name);
    }
    await s.done();
  });

  it("GitHub issues and branches are published from the shared catalogue; a tag push is not", async () => {
    const s = await setup();
    const base = { installation: { id: 7 }, repository: { full_name: "acme/app" }, sender: { login: "octo" } };
    const issue = { number: 9, title: "Bug", labels: [{ name: "p1" }], html_url: "https://github.com/acme/app/issues/9" };
    const zero = "0".repeat(40);
    await github(s, { ...base, action: "opened", issue }, "issues", "d-issue");
    await github(s, { ...base, action: "created", issue, comment: { id: 1, body: "same here" } }, "issue_comment", "d-comment");
    await github(s, { ...base, ref: "refs/heads/feat/x", before: zero, after: "a".repeat(40), created: true, deleted: false }, "push", "d-branch");
    await github(s, { ...base, ref: "refs/tags/v1", before: zero, after: "a".repeat(40), created: true, deleted: false }, "push", "d-tag");
    await s.drain();
    assert.deepEqual(s.control.events.map((e) => [e.name, e.sourceId, e.fields.action]).sort(), [
      ["github.branch", "github:d-branch", "created"], ["github.issue", "github:d-comment", "created"], ["github.issue", "github:d-issue", "opened"]]);
    assert.deepEqual((await s.rows(true)).map((r) => r.last_outcome.reason).sort(), ["mcp_event_not_applicable", ...Array(3).fill("mcp_event_published")]);
    await s.done();
  });

  it("GitHub workflow runs: a completed run is published with its own work reference; other actions are not", async () => {
    const s = await setup();
    await github(s, workflowRun(), "workflow_run", "d-run");
    await github(s, workflowRun(), "workflow_run", "d-run-again");
    await github(s, workflowRun({ run_attempt: 2, conclusion: "success" }), "workflow_run", "d-rerun");
    await github(s, workflowRun({ status: "in_progress", conclusion: null }, "in_progress"), "workflow_run", "d-started");
    await s.drain();
    const events = new Map(s.control.events.map((e) => [e.sourceId, e]));
    assert.deepEqual([...events.keys()].sort(), ["github:d-rerun", "github:d-run", "github:d-run-again"]);
    const { detail, ...event } = events.get("github:d-run")!;
    const url = "https://github.com/acme/app/actions/runs/900/attempts/1";
    assert.deepEqual(event, {
      version: 2, catalogVersion: MCP_EVENT_CATALOG_VERSION, name: "github.workflow_run", provider: "github", workspaceId: "rw_a",
      sourceId: "github:d-run", providerAccountId: "7", occurredAt: "2026-12-22T01:00:00.000Z",
      fields: { repo: "acme/app", repositoryId: "42", event: "workflow_run", action: "completed", workflowId: "3", runId: "900", runAttempt: 1, headSha: "c".repeat(40), branch: "feat/x", headRepo: "acme/app", conclusion: "failure", url },
      summary: "Workflow 3 run 900 attempt 1 failure in acme/app (cccccccccccc)",
      recordRef: { id: "github:workflow-run:42:900:1", url },
    });
    assert.equal((detail.run as any).headSha, "c".repeat(40));
    assert.deepEqual(events.get("github:d-run-again")!.recordRef, event.recordRef, "two deliveries, one run attempt");
    assert.equal(events.get("github:d-rerun")!.recordRef!.id, "github:workflow-run:42:900:2");
    assert.equal(s.files.requests.length, 4, "every action is still written to Relayfile");
    assert.deepEqual((await s.rows(true)).map((r) => r.last_outcome.reason).sort(), ["mcp_event_not_applicable", ...Array(3).fill("mcp_event_published")]);
    await s.done();
  });

  it("a workflow run forwarded without GitHub's event header is recognised from its body", async () => {
    const s = await setup();
    await nango(s, { type: "forward", from: "github-app-oauth", connectionId: "gh-a", payload: workflowRun() });
    await s.drain();
    assert.deepEqual(s.control.events.map((e) => e.name), ["github.workflow_run"]);
    await s.done();
  });

  it("a long field no filter reads is left out and marked; the full value stays in the detail", async () => {
    const s = await setup();
    const url = `https://github.com/acme/app/pull/5?${"x".repeat(1100)}`;
    await github(s, pull({ pull_request: { number: 5, title: "Fix", html_url: url } }));
    await s.drain();
    const [event] = s.control.events as [McpProviderEvent];
    assert.deepEqual([event.truncated, "url" in event.fields, (event.detail.pullRequest as any).url], [true, false, url]);
    await s.done();
  });

  it("a forward Nango flags as unverified is written to Relayfile but never published", async () => {
    const s = await setup();
    const forward = { type: "forward", from: "slack", connectionId: "sl-a", payload: slackBody() };
    await nango(s, { ...forward, unverified: true });
    await nango(s, { ...forward, payload: slackBody({}, { event_id: "Ev2" }) }, { "x-nango-webhook-unverified": "true" });
    await s.drain();
    assert.equal(s.control.attempts(), 0);
    assert.equal(s.files.requests.length, 2);
    assert.deepEqual((await s.rows(true)).map((r) => [r.state, r.last_outcome.code]), [["done", "mcp_event_unverified"], ["done", "mcp_event_unverified"]]);
    await s.done();
  });

  it("reads the unverified flag as Cloud does: anything but empty, false and 0 is flagged", () => {
    const row = (value?: string) => {
      const headers: Record<string, string> = value === undefined ? {} : { "x-nango-webhook-unverified": value };
      return { ingress: "nango" as const, provider: "github", headers };
    };
    for (const value of ["true", "TRUE", "1", "yes", "unverified", "true, true", "false, true"]) assert.equal(isUnverifiedForward(row(value), {}), true, value);
    for (const value of [undefined, "", " ", "false", "False", "0"]) assert.equal(isUnverifiedForward(row(value), {}), false, String(value));
    for (const value of [true, 1, "true", "yes", {}, []]) assert.equal(isUnverifiedForward(row(), { unverified: value }), true, JSON.stringify(value));
    for (const value of [undefined, null, false, 0, "", "false", "0"]) assert.equal(isUnverifiedForward(row("false"), { unverified: value }), false, String(value));
    assert.equal(isUnverifiedForward({ ...row("true"), ingress: "github" }, { unverified: true }), false, "a direct webhook's own signature was checked");
  });

  it("a Slack bot post without the envelope fields that name the receiving app is not published", async () => {
    const s = await setup();
    const forward = { type: "forward", from: "slack", connectionId: "sl-a" };
    const inner = (over: Record<string, unknown>) => slackBody(over).event;
    await nango(s, { ...forward, payload: inner({ bot_id: "B1", app_id: "A1" }) });
    await nango(s, { ...forward, payload: inner({ text: "from a person", ts: "1766361601.000100" }) });
    await nango(s, { ...forward, payload: slackBody({ bot_id: "B2", app_id: "A2", text: "another bot", ts: "1766361602.000100" }) });
    await s.drain();
    assert.deepEqual(s.control.events.map((e) => e.detail.text).sort(), ["another bot", "from a person"]);
    await s.done();
  });

  it("the publisher needs relay-control's bare origin", () => {
    const cfg = (url: string) => ({ RELAYCONTROL_BASE_URL: url, SELFHOST_MCP_PROVIDER_EVENTS_TOKEN: TOKEN });
    assert.throws(() => loadConfig(cfg("https://control.example/base")), /invalid configuration: RELAYCONTROL_BASE_URL/);
    assert.equal(loadConfig(cfg("https://control.example/")).SELFHOST_MCP_PROVIDER_EVENTS_TOKEN, TOKEN);
  });

  it("an installation in two workspaces publishes once per workspace", async () => {
    const s = await setup();
    await upsertBinding(s.db, { workspaceId: "rw_b", provider: "github", connectionId: "gh-b", nativeIds: { installation_id: "7" } });
    await github(s, pull());
    await s.drain();
    assert.deepEqual(s.control.events.map((e) => e.workspaceId).sort(), ["rw_a", "rw_b"]);
    await s.done();
  });

  it("nothing is published for a bad signature, an unknown workspace, a redelivery or an event nobody can subscribe to", async () => {
    const s = await setup();
    const raw = JSON.stringify(pull());
    assert.equal((await s.post("/api/v1/webhooks/github", raw, { ...sign.github(raw, "wrong"), "x-github-event": "pull_request", "x-github-delivery": "d-0" })).status, 401);
    await github(s, pull({ installation: { id: 999 } }), "pull_request", "d-unknown");
    await slack(s, slackBody({}, { team_id: "T_OTHER", event_id: "Ev9" }));
    await github(s, { action: "completed", installation: { id: 7 }, check_run: {} }, "check_run", "d-check");
    await github(s, pull());
    assert.equal((await github(s, pull())).json.duplicate, true);
    await s.drain();
    assert.equal(s.control.events.length, 1);
    assert.equal((await s.rows(true)).length, 1);
    await s.done();
  });

  it("off: no event is queued", async () => {
    const s = await setup({ enabled: false });
    await github(s, pull());
    await s.drain();
    assert.equal(s.files.requests.length, 1);
    assert.equal((await s.rows(true)).length, 0);
    await s.done();
  });
});

describe("MCP Events publisher: event time", () => {
  const ARRIVED = "2026-12-01T08:00:00.000Z";
  const base = { installation: { id: 7 }, repository: { full_name: "acme/app" }, sender: { login: "octo" } };
  const branch = (deleted: boolean) => {
    const [before, after] = deleted ? ["a".repeat(40), "0".repeat(40)] : ["0".repeat(40), "a".repeat(40)];
    return { ...base, ref: "refs/heads/feat/x", before, after, created: !deleted, deleted };
  };
  // As if the webhook had waited in the queue since then.
  const arrivedLongAgo = (s: Setup) => s.db.query("UPDATE webhook_envelopes SET received_at = $1", [ARRIVED]);

  it("an event without a provider time carries its webhook's arrival time; one with a provider time keeps it", async () => {
    const s = await setup();
    await github(s, branch(false), "push", "d-created");
    await github(s, branch(true), "push", "d-deleted");
    await github(s, pull(), "pull_request", "d-pull");
    await github(s, pull({ action: "submitted", review: { id: 1, state: "approved", user: { login: "octo" }, submitted_at: "2026-12-20T00:00:00Z" } }), "pull_request_review", "d-review");
    await arrivedLongAgo(s);
    await s.drain();
    assert.deepEqual(s.control.events.map((e) => [e.sourceId, e.occurredAt]).sort(), [
      ["github:d-created", ARRIVED], ["github:d-deleted", ARRIVED],
      ["github:d-pull", "2026-12-22T00:00:00.000Z"], ["github:d-review", "2026-12-20T00:00:00.000Z"]]);
    await s.done();
  });

  it("a deleted issue or comment carries its webhook's arrival time, not the item's old edit date", async () => {
    const s = await setup();
    const old = { created_at: "2026-01-01T00:00:00Z", updated_at: "2026-01-02T00:00:00Z" };
    const issue = { number: 9, title: "Bug", ...old };
    const comment = { id: 1, body: "same here", ...old };
    const deleted = { ...base, action: "deleted" };
    await github(s, { ...deleted, issue }, "issues", "d-issue");
    await github(s, { ...deleted, issue, comment }, "issue_comment", "d-issue-comment");
    await github(s, { ...deleted, issue: { ...issue, pull_request: {} }, comment }, "issue_comment", "d-pull-comment");
    await github(s, { ...deleted, pull_request: { number: 5, title: "Fix", ...old }, comment }, "pull_request_review_comment", "d-review-comment");
    await arrivedLongAgo(s);
    await s.drain();
    assert.deepEqual(s.control.events.map((e) => [e.sourceId, e.name, e.occurredAt]).sort(), [
      ["github:d-issue", "github.issue", ARRIVED], ["github:d-issue-comment", "github.issue", ARRIVED],
      ["github:d-pull-comment", "github.pull_request", ARRIVED], ["github:d-review-comment", "github.pull_request", ARRIVED]]);
    await s.done();
  });

  it("the arrival time is never passed into the package, which would put it before the provider's own", async () => {
    const s = await setup();
    const review = { id: 1, state: "dismissed", user: { login: "octo" }, updated_at: "2026-12-21T00:00:00Z" };
    await github(s, pull({ action: "dismissed", review }), "pull_request_review", "d-review");
    await github(s, workflowRun({ updated_at: undefined }), "workflow_run", "d-run");
    await arrivedLongAgo(s);
    await s.drain();
    const events = new Map(s.control.events.map((e) => [e.sourceId, e]));
    assert.equal(events.get("github:d-review")!.occurredAt, "2026-12-21T00:00:00.000Z");
    const run = events.get("github:d-run")!;
    assert.deepEqual([run.occurredAt, run.detail.occurredAtSource], [ARRIVED, "unknown"], "the detail does not claim a time GitHub never gave");
    await s.done();
  });

  it("the arrival time is the same on every retry and after a replay from the archive", async () => {
    let up = false;
    const s = await setup({ control: () => (up ? undefined : { status: 503 }), cfg: { MAX_ATTEMPTS: "2" } });
    await github(s, branch(false), "push", "d-created");
    await arrivedLongAgo(s);
    await s.drain();
    await makeVisible(s.db);
    await s.publisher.drain();
    const [row] = await s.rows(true);
    assert.equal(row!.state, "dead");
    assert.equal((await archiveExhausted(s.db, 0)).length, 1);
    up = true;
    await replayArchive(s.db, { ids: [row!.id] }, "test");
    await s.publisher.drain();
    assert.deepEqual(s.control.sent.map((e) => [e.sourceId, e.occurredAt]), Array(3).fill(["github:d-created", ARRIVED]));
    assert.equal(s.control.events.length, 1);
    await s.done();
  });
});

describe("MCP Events publisher: isolation from the Relayfile lane", () => {
  it("relay-control down: the write completes, the event retries, then dead-letters and replays", async () => {
    let up = false;
    const s = await setup({ control: () => (up ? undefined : { status: 503, headers: { "retry-after": "400" } }), cfg: { MAX_ATTEMPTS: "2" } });
    await github(s, pull());
    await s.drain();
    assert.equal(s.files.requests.length, 1);
    assert.equal((await s.rows(false))[0]!.state, "done");
    let [row] = await s.rows(true);
    assert.deepEqual([row!.state, row!.last_outcome.code, row!.last_outcome.status, row!.last_outcome.retryDelaySeconds], ["queued", "mcp_events_unavailable", 503, 400]);
    await makeVisible(s.db);
    await s.publisher.drain();
    [row] = await s.rows(true);
    assert.equal(row!.state, "dead");
    assert.equal((await archiveExhausted(s.db, 0)).length, 1);
    up = true;
    assert.equal((await replayArchive(s.db, { ids: [row!.id] }, "test")).length, 1);
    await s.drain();
    assert.equal(s.control.events.length, 1);
    assert.equal(s.files.requests.length, 1, "replaying an event never repeats the Relayfile write");
    await s.done();
  });

  it("Relayfile down: the event is published once although its envelope keeps retrying", async () => {
    const s = await setup({ relayfile: () => ({ status: 500 }) });
    await github(s, pull());
    await s.drain();
    await makeVisible(s.db);
    await s.drain();
    assert.equal((await s.rows(false))[0]!.attempts, 2);
    assert.equal(s.control.events.length, 1);
    await s.done();
  });

  it("a hung relay-control holds only publisher slots, and waiting events never shed webhooks", async () => {
    const s = await setup({ cfg: { GLOBAL_MAX_QUEUED: "1" } });
    await github(s, pull());
    await s.consumer.drain();
    s.app.depth.invalidate();
    assert.equal(await s.app.depth.global(), 0);
    assert.equal(await s.app.depth.mcpEvents(), 1);
    assert.equal((await github(s, pull(), "pull_request", "d-2")).status, 202, "GLOBAL_MAX_QUEUED counts webhooks only");
    assert.equal(await s.consumer.drain(), 1, "the webhooks consumer never claims an mcp-event row");
    await new Sweeper({ db: s.db, config: s.config, logger: s.logger, metrics: s.app.metrics, cooldowns: s.app.cooldowns, depth: s.app.depth }).fast();
    assert.equal(s.app.metrics.gauge("mcp_events_queued"), 2);
    assert.equal(s.app.metrics.gauge("envelopes_queued"), 0);
    await s.done();
  });

  it("a workspace's waiting events are capped; past the cap the write still completes", async () => {
    const s = await setup({ cfg: { LANE_MAX_QUEUED: "1" } });
    for (const id of ["d-1", "d-2"]) {
      await github(s, pull(), "pull_request", id);
      await s.consumer.drain();
    }
    assert.equal(s.files.requests.length, 2);
    assert.equal((await s.rows(true)).length, 1);
    assert.equal(s.app.metrics.counter("mcp_events_enqueue_total", { provider: "github", outcome: "shed" }), 1);
    assert.equal(s.logger.named("mcp_event_not_queued")[0]!.reason, "shed");
    await s.done();
  });

  it("a failing event queue never fails the write", async () => {
    const s = await setup();
    await s.db.exec("ALTER TABLE webhook_envelopes ADD CONSTRAINT no_mcp CHECK (kind <> 'mcp-event')");
    await github(s, pull());
    await s.consumer.drain();
    assert.equal((await s.rows(false))[0]!.state, "done");
    assert.equal(s.logger.named("mcp_event_not_queued")[0]!.reason, "failed");
    await s.done();
  });
});

describe("MCP Events publisher: dispositions", () => {
  const cases: [string, FakeResponse, string, string][] = [
    ["400 is terminal", { status: 400, body: { error: "invalid_request" } }, "done", "mcp_events_rejected_400"],
    ["unknown workspace is terminal", { status: 404, body: { error: "workspace_not_found" } }, "done", "mcp_events_rejected_404"],
    ["413 is terminal", { status: 413, body: { error: "event_too_large" } }, "done", "mcp_events_rejected_413"],
    ["an event relay-control does not know yet retries", { status: 409, body: { error: "unknown_event" } }, "queued", "mcp_events_unknown_event"],
    ["endpoint off retries", { status: 404, body: { error: "not_found" } }, "queued", "mcp_events_misconfigured"],
    ["a redirect is not followed and retries", { status: 302, headers: { location: "http://127.0.0.1:1/" } }, "queued", "mcp_events_unavailable"],
    ["429 retries", { status: 429 }, "queued", "mcp_events_unavailable"],
  ];
  for (const [name, response, state, code] of cases) {
    it(name, async () => {
      const s = await setup({ control: () => response });
      await github(s, pull());
      await s.drain();
      const [row] = await s.rows(true);
      assert.deepEqual([row!.state, row!.last_outcome.code], [state, code]);
      await s.done();
    });
  }

  it("a token mismatch retries and the token is never logged", async () => {
    const wrong = `wrong-${randomBytes(24).toString("hex")}`;
    const s = await setup({ token: wrong });
    await github(s, pull());
    await s.drain();
    const [row] = await s.rows(true);
    assert.deepEqual([row!.state, row!.last_outcome.code, row!.last_outcome.status], ["queued", "mcp_events_misconfigured", 401]);
    assert.ok(!JSON.stringify([s.logger, row]).includes(wrong));
    await s.done();
  });

  it("an unknown event keeps retrying past MAX_ATTEMPTS for 24 hours, and is reported once", async () => {
    let known = false;
    const s = await setup({ control: () => (known ? undefined : { status: 409, body: { error: "unknown_event" } }), cfg: { MAX_ATTEMPTS: "2" } });
    await github(s, pull());
    await github(s, pull({ action: "closed" }), "pull_request", "d-2");
    await s.consumer.drain();
    for (let i = 0; i < 4; i += 1) { await makeVisible(s.db); await s.publisher.drain(); }
    assert.deepEqual((await s.rows(true)).map((r) => [r.state, r.attempts]), [["queued", 4], ["queued", 4]]);
    assert.equal(s.logger.named("mcp_events_unknown_event").length, 1);
    assert.equal(s.app.metrics.counter("mcp_events_unknown_event_total", { name: "github.pull_request" }), 1);
    // The second event is now older than the window; the first is published once relay-control is upgraded.
    const [first, second] = await s.rows(true);
    await s.db.query("UPDATE webhook_envelopes SET received_at = now() - make_interval(secs => $2) WHERE id = $1", [second!.id, UNKNOWN_EVENT_RETRY_MS / 1000]);
    await makeVisible(s.db);
    await s.publisher.runOnce();
    await s.publisher.runOnce();
    assert.deepEqual((await s.rows(true)).map((r) => r.state), ["queued", "dead"]);
    known = true;
    await makeVisible(s.db);
    await s.publisher.drain();
    assert.equal((await s.rows(true)).find((r) => r.id === first!.id)!.state, "done");
    await s.done();
  });

  it("other failures still stop at MAX_ATTEMPTS", async () => {
    const s = await setup({ control: () => ({ status: 409, body: { error: "conflict" } }), cfg: { MAX_ATTEMPTS: "1" } });
    await github(s, pull());
    await s.drain();
    const [row] = await s.rows(true);
    assert.deepEqual([row!.state, row!.last_outcome.code], ["dead", "mcp_events_unavailable"]);
    await s.done();
  });

  it("an event over a limit is terminal without being sent, and the log names it", async () => {
    const s = await setup();
    const labels = Array.from({ length: 129 }, (_, i) => ({ name: `label-${i}` }));
    await github(s, { action: "opened", installation: { id: 7 }, repository: { full_name: "acme/app" }, issue: { number: 9, title: "Bug", labels } }, "issues", "d-big");
    await s.drain();
    const [row] = await s.rows(true);
    assert.deepEqual([row!.state, row!.last_outcome.code, s.control.attempts()], ["done", "mcp_event_too_large", 0]);
    const [log] = s.logger.named("mcp_event_refused");
    assert.deepEqual([log!.name, log!.sourceId, log!.reason], ["github.issue", "github:d-big", "fields: 128 items per list"]);
    await s.done();
  });

  it("a long description is shortened to fit the limit and sent", async () => {
    const s = await setup();
    await github(s, pull({ pull_request: { number: 5, title: "Fix", body: "😀\n".repeat(50_000) } }));
    await s.drain();
    const [event] = s.control.events as [McpProviderEvent];
    assert.equal(event.name, "github.pull_request");
    const bytes = Buffer.byteLength(JSON.stringify(event.detail));
    assert.ok(bytes > 60_000 && bytes <= 65_536, `${bytes} bytes`);
    await s.done();
  });

  it("an event whose detail is over the limit is terminal without being sent", async () => {
    const s = await setup();
    await github(s, pull({ pull_request: { number: 5, title: "x".repeat(70_000) } }));
    await s.drain();
    const [row] = await s.rows(true);
    assert.deepEqual([row!.state, row!.last_outcome.code, s.control.attempts()], ["done", "mcp_event_too_large", 0]);
    assert.match(String(s.logger.named("mcp_event_refused")[0]!.reason), /detail: 65536 bytes/);
    await s.done();
  });

  it("a size refusal from the package's own normalizer is terminal, not retried", async (t) => {
    const s = await setup();
    t.mock.method(MCP_EVENT_REGISTRY.get("github.pull_request")!.declaration, "normalize", async () => { throw new RangeError("MCP event detail metadata exceeds its budget: detail: 65536 bytes"); });
    await github(s, pull());
    await s.drain();
    const [row] = await s.rows(true);
    assert.deepEqual([row!.state, row!.last_outcome.code, s.control.attempts()], ["done", "mcp_event_too_large", 0]);
    assert.equal(s.logger.named("mcp_event_refused")[0]!.name, "github.pull_request");
    await s.done();
  });

  it("a reserved field is terminal; an ordinary error of the same type is retried", async (t) => {
    const { declaration } = MCP_EVENT_REGISTRY.get("github.pull_request")!;
    const cases: Array<[Error, string, string]> = [
      [new TypeError("fields: truncated is reserved"), "done", "mcp_event_invalid"],
      [new TypeError("Cannot read properties of undefined (reading 'id')"), "queued", "handler_error"],
      [new RangeError("Invalid time value"), "queued", "handler_error"],
    ];
    for (const [error, state, code] of cases) {
      const s = await setup();
      const mock = t.mock.method(declaration, "detail", () => { throw error; });
      await github(s, pull());
      await s.drain();
      mock.mock.restore();
      const [row] = await s.rows(true);
      assert.deepEqual([row!.state, row!.last_outcome.code, s.control.attempts()], [state, code, 0], error.message);
      await s.done();
    }
  });

  it("an event relay-control refuses is logged with its name and identity", async () => {
    const s = await setup({ control: () => ({ status: 413, body: { error: "event_too_large" } }) });
    await github(s, pull());
    await s.drain();
    const [log] = s.logger.named("mcp_event_refused");
    assert.deepEqual([log!.name, log!.sourceId, log!.code, log!.reason], ["github.pull_request", "github:d-1", "mcp_events_rejected_413", "event_too_large"]);
    await s.done();
  });

  it("the client never sends a body over relay-control's limit", async () => {
    const event = { name: "github.issue", sourceId: "s", detail: { text: "x".repeat(MAX_EVENT_BYTES) } } as unknown as McpProviderEvent;
    const client = httpMcpEventsClient({ baseUrl: "http://127.0.0.1:1", token: TOKEN, fetch: () => assert.fail("sent") });
    await assert.rejects(client.publish(event, new AbortController().signal), { code: "mcp_event_too_large" });
  });
});

describe("mcpProviderEventsFrom", () => {
  const row = (over: Record<string, unknown> = {}) => ({ ingress: "slack", provider: "slack", headers: {}, connection_id: "sl-a", native_ids: {}, received_at: new Date(0), ...over }) as any;
  const gh = (event: string) => row({ ingress: "github", provider: "github", headers: { "x-github-event": event, "x-github-delivery": "d" } });
  const names = async (...args: Parameters<typeof mcpProviderEventsFrom>) => (await mcpProviderEventsFrom(...args)).map((e) => e.name);

  it("an issue comment is one event: pull request activity only on a pull request", async () => {
    const comment = (issue: Record<string, unknown>) => ({ action: "created", issue, comment: { id: 1 }, repository: { full_name: "acme/app" } });
    assert.deepEqual(await names(gh("issue_comment"), "rw_a", comment({ number: 1 })), ["github.issue"]);
    assert.deepEqual(await names(gh("issue_comment"), "rw_a", comment({ number: 1, pull_request: {} })), ["github.pull_request"]);
  });

  it("Slack edits, deletions, own posts and unidentified bots are not published; other bots are", async () => {
    const from = async (event: Record<string, unknown>, over: Record<string, unknown> = {}) => (await mcpProviderEventsFrom(row(), "rw_a", slackBody(event, over)))[0] ?? null;
    assert.equal(await from({ subtype: "message_changed" }), null);
    assert.equal(await from({ subtype: "message_deleted" }), null);
    assert.equal(await from({ type: "reaction_added" }), null);
    assert.equal(await from({ bot_id: "B1", app_id: "A1" }), null, "own app id");
    assert.equal(await from({ user: "UBOT", bot_id: "B1" }, { authorizations: [{ is_bot: true, user_id: "UBOT" }] }), null, "own bot user");
    assert.equal(await from({ is_bot: true }), null, "unidentified bot");
    assert.equal((await from({ subtype: "bot_message", bot_id: "B2", app_id: "A2" }))!.detail.botId, "B2");
  });

  it("the account id is the provider's own, and is left out when unknown", async () => {
    const bare = slackBody().event;
    assert.equal((await mcpProviderEventsFrom(row({ native_ids: { team_id: "T9" } }), "rw_a", bare))[0]!.providerAccountId, "T9");
    assert.equal("providerAccountId" in (await mcpProviderEventsFrom(row(), "rw_a", bare))[0]!, false);
  });

  it("other providers carry no event", async () => {
    assert.deepEqual(await names(row({ provider: "linear" }), "rw_a", { type: "Issue" }), []);
  });
});

describe("MCP Events configuration", () => {
  it("the token needs 32 bytes, must be its own secret, can come from a file and is redacted", () => {
    assert.throws(() => fixtureConfig({ SELFHOST_MCP_PROVIDER_EVENTS_TOKEN: "short" }));
    assert.throws(() => fixtureConfig({ SELFHOST_MCP_PROVIDER_EVENTS_TOKEN: TOKEN, RELAYFILE_CONTROL_BROKER_SECRET: TOKEN }));
    assert.equal(resolveFileSecrets({ SELFHOST_MCP_PROVIDER_EVENTS_TOKEN_FILE: "/x" }, () => `${TOKEN}\n`).SELFHOST_MCP_PROVIDER_EVENTS_TOKEN, TOKEN);
    assert.equal(redactedConfig(fixtureConfig({ SELFHOST_MCP_PROVIDER_EVENTS_TOKEN: TOKEN })).SELFHOST_MCP_PROVIDER_EVENTS_TOKEN, "set");
  });
});
