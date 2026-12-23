import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { parse } from "yaml";
import { upsertBinding } from "../src/bindings/store.ts";
import { fixtureConfig, sign, startApp } from "./support/harness.ts";

const route = "/api/v1/webhooks/github";
const reason = "github_repository_filtered";
const dropped = { accepted: true, dropped: true, reason };

test("OpenAPI distinguishes filtered deliveries from queued and ignored responses", async () => {
  const { components } = parse(await readFile(new URL("../openapi.yaml", import.meta.url), "utf8"));
  const { oneOf } = components.responses.Ingress202.content["application/json"].schema;
  assert.ok(oneOf.some((variant: { $ref: string }) => variant.$ref === "#/components/schemas/Dropped"));
  const { Dropped, Ignored } = components.schemas;
  assert.deepEqual(Dropped.properties.reason.enum, ["missing_nango_provider_identifier", reason, "slack_channel_filtered"]);
  // With optional discriminators, a durable acknowledgment would match all three variants.
  assert.ok(Dropped.required.includes("dropped"));
  assert.ok(Ignored.required.includes("ignored"));
});

test("only omission disables the GitHub repository filter", () => {
  assert.equal(fixtureConfig().GITHUB_WEBHOOK_REPOSITORY_IDS, undefined);
  for (const ids of ["", " ", "*", "0", "001", "-1", "1.2", "1e3", "1,", "1, 2", "1,1", "9007199254740992"]) {
    assert.throws(() => fixtureConfig({ GITHUB_WEBHOOK_REPOSITORY_IDS: ids }), /GITHUB_WEBHOOK_REPOSITORY_IDS/);
  }
});

test("scoped GitHub verifies first and drops before persistence or deduplication on either route", async (t) => {
  const config = fixtureConfig({ GITHUB_WEBHOOK_REPOSITORY_IDS: "11,22", INLINE_PAYLOAD_MAX_BYTES: "1024" });
  const app = await startApp({ config });
  t.after(() => app.close());
  await upsertBinding(app.db, { workspaceId: "rw_test", provider: "github", connectionId: "gh", nativeIds: { installation_id: "42" } });
  const headers = { "x-github-event": "pull_request", "x-github-delivery": "fixed-id" };
  const common = { installation: { id: 42 }, action: "opened" };
  const allowed = { ...common, repository: { id: 11 } };
  assert.equal((await app.post(route, "{}", headers)).status, 401);
  assert.equal((await app.post(route, "{", sign.github("{"))).status, 400);
  const cases = [
    null, {}, { repositories: [allowed.repository] }, { repository: { full_name: "org/allowed" } },
    ...[33, "11", null, [11], 11.1].map((id) => ({ ...common, repository: { id }, message: "private-marker".repeat(200) })),
    { repository: { id: 33 }, installation: { id: 999 }, pull_request: { head: { repo: { id: 11 } } } },
    { ...allowed, headers, payload: { repository: { id: 33 } } },
    { ...allowed, body: { repository: { id: 33 } } },
    { ...allowed, request: { body: { repository: { id: 33 } } } },
  ];
  for (const path of [route, "/cloud" + route]) {
    for (const body of cases) {
      const raw = JSON.stringify(body);
      const result = await app.post(path, raw, { ...headers, ...sign.github(raw) });
      assert.equal(result.status, 202);
      assert.deepEqual(result.json, dropped);
    }
  }
  assert.equal(app.app.metrics.counter("ingest_dropped_total", { ingress: "github", reason }), cases.length * 2);
  assert.doesNotMatch(JSON.stringify(app.logger.events), /private-marker/);
  const excluded = { repository: { id: 33 } };
  const nested = { headers: { "X-GitHub-Event": "push", "X-GITHUB-DELIVERY": "wrapped" }, body: excluded };
  for (const path of ["/api/v1/webhooks/nango", "/cloud/api/v1/webhooks/hookdeck"]) {
    const forwards: [object, Record<string, string>][] = [
      [{ type: "forward", from: "GitHub-relay", payload: allowed }, {}],
      [allowed, headers], // raw allowed GitHub body, but not the direct route
      [{ type: "forward", from: "github_app", payload: excluded }, headers],
      [{ type: "forward", from: "my-github", payload: excluded }, headers],
      [{ type: "forward", from: "acme", payload: excluded }, headers],
      [{ type: "forward", from: "acme", payload: nested }, {}],
      [{ type: "forward", from: "acme", payload: { request: nested } }, {}],
    ];
    for (const [body, forwardedHeaders] of forwards) {
      const raw = JSON.stringify(body);
      const result = await app.post(path, raw, { ...forwardedHeaders, ...sign.nango(raw), ...sign.hookdeckLegacy(raw) });
      assert.equal(result.status, 202);
      assert.deepEqual(result.json, dropped);
    }
  }
  for (const table of ["webhook_envelopes", "webhook_payload_blobs", "webhook_delivery_claims"]) {
    assert.deepEqual((await app.db.query(`SELECT 1 FROM ${table}`)).rows, []);
  }
  for (const [id, path] of [[11, route], [22, "/cloud" + route]] as const) {
    const raw = JSON.stringify({ ...common, repository: { id } });
    const signed = { ...headers, "x-github-delivery": id === 11 ? "fixed-id" : "second", ...sign.github(raw) };
    assert.equal((await app.post(path, raw, signed)).json.queue, "webhook-events");
    assert.equal((await app.post(path, raw, signed)).json.duplicate, true);
  }
  const slack = JSON.stringify({ type: "forward", from: "slack", payload: {} });
  const partial = { ...sign.nango(slack), "x-github-event": "push" };
  assert.equal((await app.post("/api/v1/webhooks/nango", slack, partial)).json.queue, "webhook-events");
});
