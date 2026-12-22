/**
 * MCP Events publisher (docs/mcp-events-publisher.md): signed webhook →
 * ingress → queue → publisher → an in-process relay-control that applies the
 * real endpoint's bearer check and strict envelope shapes.
 */
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { describe, it } from "node:test";
import { upsertBinding } from "../src/bindings/store.ts";
import { type Config, loadConfig, redactedConfig, resolveFileSecrets } from "../src/config.ts";
import { Consumer } from "../src/consumer/consumer.ts";
import { Sweeper } from "../src/consumer/sweeper.ts";
import { isUnverifiedForward, type McpProviderEvent, mcpProviderEventFrom } from "../src/mcp-events/events.ts";
import { httpMcpEventsClient, MAX_EVENT_BYTES, PROVIDER_EVENTS_PATH, publishMcpEvent } from "../src/mcp-events/publisher.ts";
import { archiveExhausted, replayArchive } from "../src/queue/dlq.ts";
import { RelayfileClient } from "../src/relayfile/client.ts";
import { fakeRelayfile, type FakeResponse, FIXTURE, fixtureConfig, listen, makeVisible, sign, startApp } from "./support/harness.ts";

const TOKEN = `fixture-mcp-${randomBytes(24).toString("hex")}`;

/** relay-control's strict top-level shapes (provider-ingest.ts); an extra or missing key is its 400. */
function accepts(body: any): boolean {
  const keys = Object.keys(body).filter((k) => k !== "deliveryId").sort().join();
  if (!/^rw_[A-Za-z0-9_-]{1,128}$/.test(body.workspaceId)) return false;
  if (body.deliveryId !== undefined && (typeof body.deliveryId !== "string" || !body.deliveryId)) return false;
  if (body.name === "github.pull_request") return keys === "eventType,name,payload,workspaceId" && typeof body.payload === "object";
  if (body.name === "slack.message.created") return keys === "connectionId,name,record,workspaceId" && Boolean(body.connectionId && body.record.channel && body.record.ts);
  return false;
}

async function fakeRelayControl(respond?: (n: number) => FakeResponse | undefined) {
  const events: McpProviderEvent[] = [];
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
    const scripted = respond?.(attempts);
    if (scripted) return reply(scripted);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    if (!accepts(body)) return reply({ status: 400, body: { error: "invalid_request" } });
    events.push(body);
    reply({ status: 202, body: { queued: 1 } });
  });
  return { url: server.url, events, attempts: () => attempts, close: server.close };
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
  it("direct GitHub: publishes the raw payload and still writes to Relayfile", async () => {
    const s = await setup();
    assert.equal((await github(s, pull())).status, 202);
    await s.drain();
    assert.deepEqual(s.control.events, [{ workspaceId: "rw_a", name: "github.pull_request", eventType: "pull_request.opened", payload: pull(), deliveryId: "d-1" }]);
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
    const [message, mention] = s.control.events as Extract<McpProviderEvent, { name: "slack.message.created" }>[];
    const { _webhook, ...record } = message!.record as any;
    assert.deepEqual(record, { channel: "C1", ts: "1766361600.000100", text: "hello", channel_type: "channel", user: "U1", thread_ts: "1766361500.000100" });
    assert.equal(_webhook.eventType, "message.created");
    assert.deepEqual([message!.connectionId, message!.deliveryId], ["sl-a", "Ev1"]);
    assert.deepEqual([(mention!.record as any)._webhook.eventType, mention!.record.ts], ["app_mention", record.ts]);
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
    assert.deepEqual(gh.map((e) => [e.eventType, e.deliveryId]).sort(), [["pull_request.closed", undefined], ["pull_request.opened", "n-1"], ["pull_request.opened", "n-2"]]);
    assert.ok(gh.every((e) => (e.payload as any).repository.full_name === "acme/app"), "always the GitHub body, never Nango's wrapper");
    assert.equal(s.control.events.filter((e) => e.name === "slack.message.created").length, 1);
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
    assert.deepEqual(s.control.events.map((e) => (e as Extract<McpProviderEvent, { name: "slack.message.created" }>).record.text).sort(), ["another bot", "from a person"]);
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

  it("an event over relay-control's body limit is terminal without being sent", async () => {
    const s = await setup();
    await github(s, pull({ filler: "x".repeat(MAX_EVENT_BYTES) }));
    await s.publisher.drain();
    await s.drain();
    const [row] = await s.rows(true);
    assert.deepEqual([row!.state, row!.last_outcome.code, s.control.attempts()], ["done", "mcp_event_too_large", 0]);
    await s.done();
  });
});

describe("mcpProviderEventFrom", () => {
  const row = (over: Record<string, unknown> = {}) => ({ ingress: "slack", provider: "slack", headers: {}, connection_id: "sl-a", received_at: new Date(0), ...over }) as any;
  const gh = (event: string) => row({ ingress: "github", provider: "github", headers: { "x-github-event": event, "x-github-delivery": "d" } });

  it("an issue comment is pull request activity only on a pull request", () => {
    const comment = (issue: Record<string, unknown>) => ({ action: "created", issue, comment: { id: 1 }, repository: { full_name: "acme/app" } });
    assert.equal(mcpProviderEventFrom(gh("issue_comment"), "rw_a", comment({ number: 1 })), null);
    assert.equal((mcpProviderEventFrom(gh("issue_comment"), "rw_a", comment({ number: 1, pull_request: {} })) as any).eventType, "issue_comment.created");
  });

  it("Slack edits, deletions, own posts and unidentified bots are not published; other bots are", () => {
    const from = (event: Record<string, unknown>, over: Record<string, unknown> = {}) => mcpProviderEventFrom(row(), "rw_a", slackBody(event, over));
    assert.equal(from({ subtype: "message_changed" }), null);
    assert.equal(from({ subtype: "message_deleted" }), null);
    assert.equal(from({ type: "reaction_added" }), null);
    assert.equal(from({ bot_id: "B1", app_id: "A1" }), null, "own app id");
    assert.equal(from({ user: "UBOT", bot_id: "B1" }, { authorizations: [{ is_bot: true, user_id: "UBOT" }] }), null, "own bot user");
    assert.equal(from({ is_bot: true }), null, "unidentified bot");
    assert.equal((from({ subtype: "bot_message", bot_id: "B2", app_id: "A2" }) as any).record.bot_id, "B2");
  });

  it("other providers carry no event", () => {
    assert.equal(mcpProviderEventFrom(row({ provider: "linear" }), "rw_a", { type: "Issue" }), null);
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
