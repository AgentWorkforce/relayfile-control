import { createPublicKey, verify, type KeyObject } from "node:crypto";
import { open } from "node:fs/promises";
import type { Config } from "../config.ts";
import type { Logger } from "../observability/log.ts";

/**
 * §11 entitlement: relayfile is a licence add-on, checked offline. With no
 * licence document or file the installation is entitled, reported as
 * `source: "unconfigured"` (decision A, 2026-11-09). With one, it is verified
 * locally (`<base64url(payload JSON)>.<base64url(Ed25519 sig)>`, signature over
 * `"relaycontrol-license-v1\n" + payload`) and must carry `features ∋ relayfile`
 * and an `expires_at` in the future. The last good result is honoured for
 * ENTITLEMENT_GRACE_SECONDS while the document cannot be read or its public
 * key is unusable; a definitive refusal ends that at once.
 *
 * relay-control is not asked: it dropped licensing (relay-control#47), so the
 * former `RELAYCONTROL_SERVICE_TOKEN` check could never pass (issue #28).
 */

export const LICENSE_SIGNATURE_PREFIX = "relaycontrol-license-v1\n";
const ED25519_SPKI_PREFIX = Buffer.from("302a300506032b6570032100", "hex");
const MAX_DOCUMENT_BYTES = 16 * 1024;

export type EntitlementStatus = {
  entitled: boolean;
  source: "license_document" | "grace" | "unconfigured" | null;
  reason: string;
  checkedAt: string | null;
  lastGoodAt: string | null;
};

export interface Entitlement {
  isEntitled(): boolean;
  status(): EntitlementStatus;
}

/** Fixed entitlement (tests, and the e2e harness). */
export class StaticEntitlement implements Entitlement {
  constructor(private entitled = true, private reason = entitled ? "static" : "not_entitled") {}
  set(entitled: boolean, reason = entitled ? "static" : "not_entitled"): void {
    this.entitled = entitled;
    this.reason = reason;
  }
  isEntitled(): boolean {
    return this.entitled;
  }
  status(): EntitlementStatus {
    return { entitled: this.entitled, source: this.entitled ? "license_document" : null, reason: this.reason, checkedAt: null, lastGoodAt: null };
  }
}

/** PEM (SPKI) or base64 of a raw 32-byte Ed25519 key. Throws when malformed. */
export function parseLicensePublicKey(value: string): KeyObject {
  const trimmed = value.trim();
  if (trimmed.startsWith("-----BEGIN")) {
    const key = createPublicKey(trimmed);
    if (key.asymmetricKeyType !== "ed25519") throw new Error("licence public key must be Ed25519");
    return key;
  }
  const raw = Buffer.from(trimmed, "base64");
  if (raw.length !== 32) throw new Error("licence public key must be base64 of exactly 32 bytes");
  return createPublicKey({ key: Buffer.concat([ED25519_SPKI_PREFIX, raw]), format: "der", type: "spki" });
}

export type LicenseCheck = { ok: true; expiresAt: string } | { ok: false; reason: string };

/** Verify a licence document for the `relayfile` feature at `nowMs`. */
export function verifyLicenseForRelayfile(document: string, publicKey: KeyObject, nowMs = Date.now()): LicenseCheck {
  const trimmed = document.trim();
  if (Buffer.byteLength(trimmed) > MAX_DOCUMENT_BYTES) return { ok: false, reason: "license_too_large" };
  const parts = trimmed.split(".");
  const b64 = (s: string | undefined) => (s && /^[A-Za-z0-9_-]+$/.test(s) ? Buffer.from(s, "base64url") : null);
  const payload = parts.length === 2 ? b64(parts[0]) : null;
  const signature = parts.length === 2 ? b64(parts[1]) : null;
  if (!payload || !signature || signature.length !== 64) return { ok: false, reason: "license_malformed" };
  let signed = false;
  try {
    signed = verify(null, Buffer.concat([Buffer.from(LICENSE_SIGNATURE_PREFIX), payload]), publicKey, signature);
  } catch {
    signed = false;
  }
  if (!signed) return { ok: false, reason: "license_bad_signature" };
  let claims: Record<string, unknown>;
  try {
    const parsed: unknown = JSON.parse(payload.toString("utf8"));
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("not an object");
    claims = parsed as Record<string, unknown>;
  } catch {
    return { ok: false, reason: "license_malformed" };
  }
  if (claims.v !== 1) return { ok: false, reason: "license_malformed" };
  const expiresAt = typeof claims.expires_at === "string" ? Date.parse(claims.expires_at) : Number.NaN;
  if (!Number.isFinite(expiresAt)) return { ok: false, reason: "license_malformed" };
  if (expiresAt <= nowMs) return { ok: false, reason: "license_expired" };
  const features = Array.isArray(claims.features) ? claims.features : [];
  if (!features.includes("relayfile")) return { ok: false, reason: "license_missing_feature" };
  return { ok: true, expiresAt: claims.expires_at as string };
}

export type RefreshingEntitlementOptions = {
  licenseDocument?: string;
  licenseFile?: string;
  publicKey?: string;
  graceSeconds: number;
  now?: () => number;
};

export const UNCONFIGURED_REASON = "no_entitlement_source_configured";

export class RefreshingEntitlement implements Entitlement {
  private state: EntitlementStatus;
  private lastGoodMs: number | null = null;
  /** True when a licence document or file is set. */
  readonly configured: boolean;
  private readonly now: () => number;
  private key: KeyObject | null = null;
  private keyError: string | null = null;

  constructor(private readonly opts: RefreshingEntitlementOptions) {
    this.now = opts.now ?? (() => Date.now());
    this.configured = Boolean(opts.licenseDocument || opts.licenseFile);
    // Unconfigured is entitled from construction so nothing is refused before the first refresh.
    this.state = this.configured
      ? { entitled: false, source: null, reason: "not_checked", checkedAt: null, lastGoodAt: null }
      : { entitled: true, source: "unconfigured", reason: UNCONFIGURED_REASON, checkedAt: null, lastGoodAt: null };
    if (opts.publicKey) {
      try {
        this.key = parseLicensePublicKey(opts.publicKey);
      } catch {
        this.keyError = "license_public_key_invalid";
      }
    }
  }

  isEntitled(): boolean {
    return this.state.entitled;
  }

  status(): EntitlementStatus {
    return { ...this.state };
  }

  private async checkDocument(): Promise<{ ok: boolean; reason: string }> {
    let doc = this.opts.licenseDocument;
    if (!doc && this.opts.licenseFile) {
      try {
        const handle = await open(this.opts.licenseFile, "r");
        try {
          const buf = Buffer.alloc(MAX_DOCUMENT_BYTES + 1);
          const { bytesRead } = await handle.read(buf, 0, buf.length, 0);
          if (bytesRead > MAX_DOCUMENT_BYTES) return { ok: false, reason: "license_too_large" };
          doc = buf.subarray(0, bytesRead).toString("utf8");
        } finally {
          await handle.close();
        }
      } catch {
        return { ok: false, reason: "license_file_unreadable" };
      }
    }
    // An empty file (say, half-way through a rotation) is an outage, not a refusal: grace still applies.
    if (!doc) return { ok: false, reason: "license_file_empty" };
    if (!this.key) return { ok: false, reason: this.keyError ?? "license_public_key_missing" };
    const check = verifyLicenseForRelayfile(doc, this.key, this.now());
    return check.ok ? { ok: true, reason: "license_document_valid" } : { ok: false, reason: check.reason };
  }

  async refresh(): Promise<EntitlementStatus> {
    const nowMs = this.now();
    if (!this.configured) {
      this.state = { entitled: true, source: "unconfigured", reason: UNCONFIGURED_REASON, checkedAt: new Date(nowMs).toISOString(), lastGoodAt: null };
      return this.status();
    }
    const document = await this.checkDocument();
    const checkedAt = new Date(nowMs).toISOString();
    if (document.ok) {
      this.lastGoodMs = nowMs;
      this.state = {
        entitled: true,
        source: "license_document",
        reason: document.reason,
        checkedAt,
        lastGoodAt: checkedAt,
      };
      return this.status();
    }
    const { reason } = document;
    // A definitive "not entitled" answer (or a tampered/invalid licence) ends grace for good:
    // the last good result is forgotten, so a later outage cannot re-entitle. Only unavailability is covered.
    const DEFINITIVE = new Set(["license_expired", "license_missing_feature", "license_bad_signature", "license_malformed", "license_too_large"]);
    if (DEFINITIVE.has(reason)) this.lastGoodMs = null;
    const inGrace = this.lastGoodMs !== null && nowMs - this.lastGoodMs <= this.opts.graceSeconds * 1000;
    this.state = {
      entitled: inGrace,
      source: inGrace ? "grace" : null,
      reason,
      checkedAt,
      lastGoodAt: this.lastGoodMs === null ? null : new Date(this.lastGoodMs).toISOString(),
    };
    return this.status();
  }
}

/** The configured entitlement. Logs once when the retired online check's token is still set; it changes nothing. */
export function entitlementFromConfig(config: Config, logger: Logger): RefreshingEntitlement {
  if (config.RELAYCONTROL_SERVICE_TOKEN) {
    logger.event("setting_ignored", { area: "entitlement", setting: "RELAYCONTROL_SERVICE_TOKEN", reason: "online_licence_check_removed" });
  }
  return new RefreshingEntitlement({
    ...(config.RELAYCONTROL_LICENSE_DOC ? { licenseDocument: config.RELAYCONTROL_LICENSE_DOC } : {}),
    ...(config.RELAYCONTROL_LICENSE_FILE ? { licenseFile: config.RELAYCONTROL_LICENSE_FILE } : {}),
    ...(config.RELAYCONTROL_LICENSE_PUBLIC_KEY ? { publicKey: config.RELAYCONTROL_LICENSE_PUBLIC_KEY } : {}),
    graceSeconds: config.ENTITLEMENT_GRACE_SECONDS,
  });
}
