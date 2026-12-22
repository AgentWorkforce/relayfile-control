import assert from "node:assert/strict";
import { generateKeyPairSync, sign as edSign } from "node:crypto";
import { describe, it } from "node:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { testConfig } from "../src/config.ts";
import { entitlementFromConfig, LICENSE_SIGNATURE_PREFIX, RefreshingEntitlement, UNCONFIGURED_REASON, parseLicensePublicKey, verifyLicenseForRelayfile } from "../src/entitlement/entitlement.ts";
import { MemoryLogger } from "../src/observability/log.ts";

// Key pair generated at test time only; never committed.
const { publicKey, privateKey } = generateKeyPairSync("ed25519");
const rawPub = publicKey.export({ format: "der", type: "spki" }).subarray(12).toString("base64");
const pem = publicKey.export({ format: "pem", type: "spki" }).toString();

function licence(claims: Record<string, unknown>, key = privateKey): string {
  const payload = Buffer.from(JSON.stringify(claims));
  const sig = edSign(null, Buffer.concat([Buffer.from(LICENSE_SIGNATURE_PREFIX), payload]), key);
  return `${payload.toString("base64url")}.${sig.toString("base64url")}`;
}
const good = { v: 1, license_id: "00000000-0000-4000-8000-000000000001", customer: "fixture", issued_at: "2026-01-01T00:00:00Z", expires_at: "2099-01-01T00:00:00Z", features: ["relayfile"], seats: 5 };

describe("licence verifier (§11)", () => {
  const key = parseLicensePublicKey(rawPub);
  it("good", () => assert.deepEqual(verifyLicenseForRelayfile(licence(good), key), { ok: true, expiresAt: good.expires_at }));
  it("expired", () => assert.deepEqual(verifyLicenseForRelayfile(licence({ ...good, expires_at: "2020-01-01T00:00:00Z" }), key), { ok: false, reason: "license_expired" }));
  it("wrong feature", () => assert.deepEqual(verifyLicenseForRelayfile(licence({ ...good, features: ["flows"] }), key), { ok: false, reason: "license_missing_feature" }));
  it("bad signature", () => {
    const other = generateKeyPairSync("ed25519").privateKey;
    assert.deepEqual(verifyLicenseForRelayfile(licence(good, other), key), { ok: false, reason: "license_bad_signature" });
  });
  it("tampered payload", () => {
    const [, sig] = licence(good).split(".");
    const tampered = Buffer.from(JSON.stringify({ ...good, seats: 500 })).toString("base64url");
    assert.deepEqual(verifyLicenseForRelayfile(`${tampered}.${sig}`, key), { ok: false, reason: "license_bad_signature" });
  });
  it("malformed", () => assert.deepEqual(verifyLicenseForRelayfile("nope", key), { ok: false, reason: "license_malformed" }));
  it("PEM and raw base64 keys both parse", () => {
    assert.equal(parseLicensePublicKey(pem).asymmetricKeyType, "ed25519");
    assert.throws(() => parseLicensePublicKey("AAAA"));
  });
});

describe("RefreshingEntitlement", () => {
  it("offline document source", async () => {
    const e = new RefreshingEntitlement({ licenseDocument: licence(good), publicKey: rawPub, graceSeconds: 60 });
    assert.equal((await e.refresh()).entitled, true);
    assert.equal(e.status().source, "license_document");
  });
  it("nothing configured → entitled, source unconfigured (decision A), before and after refresh", async () => {
    const e = new RefreshingEntitlement({ graceSeconds: 60 });
    assert.equal(e.configured, false);
    assert.equal(e.isEntitled(), true, "entitled before the first refresh");
    assert.deepEqual(e.status(), { entitled: true, source: "unconfigured", reason: "no_entitlement_source_configured", checkedAt: null, lastGoodAt: null });
    const s = await e.refresh();
    assert.equal(s.entitled, true);
    assert.equal(s.source, "unconfigured");
    assert.equal(typeof s.checkedAt, "string");
    assert.equal(s.lastGoodAt, null);
  });
  it("a configured document still gates: not entitled before refresh, or when it cannot be checked", async () => {
    const file = new RefreshingEntitlement({ licenseFile: "/nonexistent/relayfile.licence", publicKey: rawPub, graceSeconds: 60 });
    assert.equal(file.configured, true);
    assert.deepEqual([file.isEntitled(), file.status().reason], [false, "not_checked"]);
    assert.deepEqual([(await file.refresh()).entitled, file.status().reason], [false, "license_file_unreadable"]);
    const doc = new RefreshingEntitlement({ licenseDocument: licence(good), graceSeconds: 60 });
    assert.deepEqual([(await doc.refresh()).entitled, doc.status().reason], [false, "license_public_key_missing"]);
  });
  it("grace covers a missing or empty licence file until it expires; a refusal ends it for good", async () => {
    const dir = await mkdtemp(path.join(tmpdir(), "licence-"));
    const file = path.join(dir, "licence");
    try {
      await writeFile(file, licence(good));
      let now = Date.parse("2026-06-01T00:00:00Z");
      const e = new RefreshingEntitlement({ licenseFile: file, publicKey: rawPub, graceSeconds: 100, now: () => now });
      const check = async () => { const s = await e.refresh(); return [s.entitled, s.source, s.reason]; };
      assert.deepEqual(await check(), [true, "license_document", "license_document_valid"]);
      now += 50_000;
      await writeFile(file, "");
      assert.deepEqual(await check(), [true, "grace", "license_file_empty"]);
      await rm(file);
      assert.deepEqual(await check(), [true, "grace", "license_file_unreadable"]);
      now += 60_000;
      assert.deepEqual(await check(), [false, null, "license_file_unreadable"], "grace expired");
      await writeFile(file, licence(good));
      assert.equal((await check())[0], true);
      await writeFile(file, licence({ ...good, features: ["flows"] }));
      assert.deepEqual(await check(), [false, null, "license_missing_feature"]);
      await rm(file);
      assert.deepEqual(await check(), [false, null, "license_file_unreadable"], "an outage after a refusal stays refused");
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe("entitlement from configuration (issue #28)", () => {
  const token = { RELAYCONTROL_SERVICE_TOKEN: "fixture-service-token", RELAYCONTROL_BASE_URL: "http://127.0.0.1:9" };
  const document = (claims = good) => ({ RELAYCONTROL_LICENSE_DOC: licence(claims), RELAYCONTROL_LICENSE_PUBLIC_KEY: rawPub });
  const expired = { ...good, expires_at: "2020-01-01T00:00:00Z" };
  const rows: [string, Parameters<typeof testConfig>[0], boolean, string][] = [
    ["nothing set", {}, true, UNCONFIGURED_REASON],
    ["only relay-control's URL, as Flows need", { RELAYCONTROL_BASE_URL: token.RELAYCONTROL_BASE_URL }, true, UNCONFIGURED_REASON],
    ["service token and URL", token, true, UNCONFIGURED_REASON],
    ["service token without a URL", { RELAYCONTROL_SERVICE_TOKEN: token.RELAYCONTROL_SERVICE_TOKEN }, true, UNCONFIGURED_REASON],
    ["valid document", document(), true, "license_document_valid"],
    ["valid document and service token", { ...document(), ...token }, true, "license_document_valid"],
    ["expired document", document(expired), false, "license_expired"],
    ["expired document and service token", { ...document(expired), ...token }, false, "license_expired"],
    ["document without the relayfile feature", document({ ...good, features: ["flows"] }), false, "license_missing_feature"],
    ["document without a public key", { RELAYCONTROL_LICENSE_DOC: licence(good) }, false, "license_public_key_missing"],
  ];
  for (const [name, env, entitled, reason] of rows) {
    it(`${name} → ${entitled ? "entitled" : "not entitled"}`, async () => {
      const logger = new MemoryLogger();
      const e = entitlementFromConfig(testConfig(env), logger);
      await e.refresh();
      const s = await e.refresh();
      assert.deepEqual([s.entitled, s.reason], [entitled, reason]);
      const ignored = logger.named("setting_ignored");
      assert.equal(ignored.length, env?.RELAYCONTROL_SERVICE_TOKEN ? 1 : 0, "logged once, only when the token is set");
      assert.ok(!JSON.stringify(ignored).includes("fixture-service-token"), "the value is never logged");
    });
  }
});
