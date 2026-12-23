import assert from "node:assert/strict";
import test from "node:test";
import { redactedConfig } from "../src/config.ts";
import { upsertBinding } from "../src/bindings/store.ts";
import { fixtureConfig, sign, startApp } from "./support/harness.ts";

const route = "/api/v1/webhooks/slack";
const pair = "T0123456789:C0123456789";
const reason = "slack_channel_filtered";
const direct = { NANGO_WEBHOOK_SECRET: "", HOOKDECK_WEBHOOK_SECRET: "", DROPBOX_APP_SECRET: "" };
const dropped = { accepted: true, dropped: true, reason };

test("Slack filters require unique literal team and channel pairs", () => {
  assert.equal(fixtureConfig().SLACK_WEBHOOK_PUBLIC_CHANNELS, undefined);
  for (const value of ["", " ", "*", pair + ",", pair + "," + pair, pair.toLowerCase(), pair.replace(":C", ":G"),
    pair.replace(":C", ":D"), pair.replace("T", "E"), "C0123456789", pair + ":extra", "T0123456789:general"]) {
    assert.throws(() => fixtureConfig({ ...direct, SLACK_WEBHOOK_PUBLIC_CHANNELS: value }), /SLACK_WEBHOOK_PUBLIC_CHANNELS/);
  }
});

test("direct Slack scope cannot start with any forwarding credential", () => {
  for (const key of Object.keys(direct)) {
    assert.throws(() => fixtureConfig({ ...direct, [key]: "fixture", SLACK_WEBHOOK_PUBLIC_CHANNELS: pair }),
      /requires direct ingress only/);
  }
});

test("signed Slack scope filters before storage and keeps approved messages, mentions and replies", async t => {
  const config = fixtureConfig({ ...direct, SLACK_WEBHOOK_PUBLIC_CHANNELS: pair + ",T9999999999:C9999999999", INLINE_PAYLOAD_MAX_BYTES: "1024" });
  assert.equal(redactedConfig(config).SLACK_WEBHOOK_PUBLIC_CHANNELS, "set");
  assert.doesNotMatch(JSON.stringify(redactedConfig(config)), /T0123456789|C0123456789/);
  const app = await startApp({ config });
  t.after(() => app.close());
  await upsertBinding(app.db, { workspaceId: "rw_test", provider: "slack", connectionId: "sl", nativeIds: { team_id: "T0123456789" } });
  const event = { type: "message", channel_type: "channel", channel: "C0123456789", ts: "123.456" };
  const base = { type: "event_callback", team_id: "T0123456789", event_id: "Ev1", event };
  const verify = JSON.stringify({ type: "url_verification", challenge: "ok" });
  assert.equal((await app.post(route, verify, {})).status, 401);
  assert.deepEqual((await app.post(route, verify, sign.slack(verify))).json, { challenge: "ok" });
  const cases = [
    null, {}, { ...base, team_id: "T9999999999" }, { ...base, event: null }, { ...base, type: "forward" },
    { ...base, payload: base }, { ...base, request: base }, { ...base, body: base },
    ...[{ channel: "C9999999999" }, { channel: "D0123456789" }, { channel: ["C0123456789"] }, { channel_type: "group" },
      { channel_type: "im" }, { channel_type: "mpim" }, { channel_type: undefined, type: "app_mention" },
      { subtype: "message_deleted" }, { subtype: "message_changed" }, { type: "reaction_added" }]
      .map(change => ({ ...base, event: { ...event, ...change, text: "excluded-message".repeat(200) } })),
  ];
  for (const path of [route, "/cloud" + route]) {
    for (const body of cases) {
      const raw = JSON.stringify(body);
      const result = await app.post(path, raw, sign.slack(raw));
      assert.equal(result.status, 202);
      assert.deepEqual(result.json, dropped);
    }
  }
  assert.equal(app.app.metrics.counter("ingest_dropped_total", { ingress: "slack", reason }), cases.length * 2);
  for (const path of ["/api/v1/webhooks/nango", "/cloud/api/v1/webhooks/hookdeck"]) {
    for (const payload of [base, { request: { headers: sign.slack("{}"), body: base } }]) {
      const raw = JSON.stringify({ type: "forward", from: "custom", payload });
      const result = await app.post(path, raw, { ...sign.nango(raw), ...sign.hookdeckLegacy(raw) });
      assert.equal(result.status, 503);
      assert.equal(result.json.error, "ingress_not_configured");
    }
  }
  assert.doesNotMatch(JSON.stringify(app.logger.events), /excluded-message/);
  for (const table of ["webhook_envelopes", "webhook_payload_blobs", "webhook_delivery_claims"]) {
    assert.deepEqual((await app.db.query(`SELECT 1 FROM ${table}`)).rows, []);
  }
  for (const [i, extra] of [{}, { type: "app_mention" }, { thread_ts: "120.111" }].entries()) {
    const raw = JSON.stringify({ ...base, event_id: "Ev" + (i + 1), event: { ...event, ...extra } });
    const path = i === 1 ? "/cloud" + route : route;
    assert.equal((await app.post(path, raw, sign.slack(raw))).json.queue, "webhook-events");
    assert.equal((await app.post(path, raw, sign.slack(raw))).json.duplicate, true);
  }
  const lanes = await app.db.query("SELECT lane FROM webhook_envelopes");
  assert.deepEqual(lanes.rows.map(row => row.lane), ["rw_test", "rw_test", "rw_test"]);
});
