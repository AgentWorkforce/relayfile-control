import { exceededMcpEventDetailLimit, MCP_EVENT_CATALOG_VERSION, MCP_EVENT_REGISTRY, type McpEventFields, type McpEventInput, type McpEventRecordRef } from "@relayfile/mcp-events";
import { providerFamily } from "../envelope/classify.ts";
import type { EnvelopeRow } from "../envelope/model.ts";
import { TerminalHandlerError } from "../relayfile/client.ts";

/**
 * The provider events relay-control's MCP Events endpoint accepts, built from
 * one verified, workspace-resolved webhook envelope. `@relayfile/mcp-events`
 * owns what an event is (names, fields, summary, dedupe identity); this only
 * unwraps the transport and wraps the result in relay-control's version 2
 * envelope (AgentWorkforce/relay-control#581, its docs/mcp-oauth.md).
 */
export type McpProviderEvent = {
  version: 2;
  catalogVersion: string;
  name: string;
  provider: string;
  workspaceId: string;
  /** Dedupe identity: the same for a retry and for either ingress route. */
  sourceId: string;
  /** The provider's own id for the installation; relay-control finds its connection by it. */
  providerAccountId?: string;
  /** The provider's time for the event, else when its webhook arrived. */
  occurredAt: string;
  fields: McpEventFields;
  summary: string;
  truncated?: true;
  detail: Record<string, unknown>;
  /** What the event is about, when the package names it: two deliveries for one workflow run attempt share its `id`. */
  recordRef?: McpEventRecordRef;
};

/** One unwrapped provider event, before the registry has said which MCP events it is. */
type Source = Pick<McpEventInput, "eventType" | "payload" | "deliveryId"> & { provider: string; providerAccountId: string | null };

/** `ingress`, not `kind`, tells a Nango envelope from a direct one: the queued row to publish has its own kind. */
type SourceRow = Pick<EnvelopeRow, "ingress" | "provider" | "headers">;

/** `issues` for `issues.opened`. */
const family = (eventType: string) => eventType.split(".")[0]!;
const GITHUB_KINDS = new Set(MCP_EVENT_REGISTRY.list().filter((e) => e.providerId === "github").flatMap((e) => e.sourceWebhookTypes.map(family)));
const SLACK_KINDS = new Set(["message", "app_mention"]);

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}
const object = (v: unknown): Record<string, unknown> | null => (isObject(v) ? v : null);
const text = (v: unknown): string | null => (typeof v === "string" && v.trim() ? v.trim() : null);
/** An id short enough for relay-control. A longer delivery id is left out, and the event is then deduped by its content. */
const id = (v: unknown): string | null => {
  const value = typeof v === "number" ? String(v) : text(v);
  return value && value.length <= 256 ? value : null;
};

/**
 * Whether an envelope could carry an MCP event, from its queue row alone (the
 * payload is not read). A Nango GitHub forward may name its event only inside
 * the body, so one without the header is a candidate; the build step decides.
 */
export function isMcpEventCandidate(row: SourceRow & Pick<EnvelopeRow, "kind" | "event_type">): boolean {
  if (row.kind !== "provider-webhook" && row.kind !== "nango-forward") return false;
  switch (providerFamily(row.provider)) {
    case "github": {
      const event = row.headers["x-github-event"];
      return event ? GITHUB_KINDS.has(event) : row.kind === "nango-forward";
    }
    case "slack":
      return row.event_type !== null && SLACK_KINDS.has(row.event_type);
    default:
      return false;
  }
}

/** Nango's `{type, from, connectionId, payload}` → `payload`; a direct or raw forward is already the provider body. */
function providerBody(row: SourceRow, payload: unknown): Record<string, unknown> | null {
  const outer = object(payload);
  if (outer && (row.ingress === "nango" || row.ingress === "hookdeck") && typeof outer.type === "string" && isObject(outer.payload)) return outer.payload;
  return outer;
}

/**
 * Nango signs every forward, including ones whose provider signature it did not
 * check, and flags those (header, and `unverified` in its wrapper). Its
 * signature then proves only that Nango sent it: anyone who knows the
 * integration's webhook URL could have written the event. As in Cloud, any
 * value except an empty one, "false" and "0" counts as flagged, so an
 * unexpected spelling fails closed.
 */
export function isUnverifiedForward(row: SourceRow, payload: unknown): boolean {
  if (row.ingress !== "nango" && row.ingress !== "hookdeck") return false;
  return isFlagged(row.headers["x-nango-webhook-unverified"]) || isFlagged(object(payload)?.unverified);
}

function isFlagged(value: unknown): boolean {
  if (value === undefined || value === null) return false;
  return typeof value === "object" || !["", "false", "0"].includes(String(value).trim().toLowerCase());
}

function headerOf(headers: Record<string, unknown> | null, name: string): string | null {
  for (const [key, value] of Object.entries(headers ?? {})) if (key.toLowerCase() === name) return text(value);
  return null;
}

/** GitHub's event kind from the body, for a forward that carries no x-github-event anywhere. */
function inferGitHubKind(body: Record<string, unknown>): string | null {
  if (isObject(body.pull_request)) {
    if (isObject(body.comment)) return "pull_request_review_comment";
    return isObject(body.review) ? "pull_request_review" : "pull_request";
  }
  if (isObject(body.workflow_run)) return "workflow_run";
  if (isObject(body.issue)) return isObject(body.comment) ? "issue_comment" : "issues";
  return typeof body.ref === "string" && typeof body.before === "string" && typeof body.after === "string" ? "push" : null;
}

/** Nango can nest the original request (`{headers, body}` or `{request: {headers, body}}`) inside its payload. */
function unwrapGitHub(row: SourceRow, payload: unknown): { kind: string; body: Record<string, unknown>; deliveryId: string | null } | null {
  const outer = providerBody(row, payload);
  if (!outer) return null;
  const request = object(outer.request);
  const headers = object(outer.headers) ?? object(request?.headers);
  const body =
    object(outer.body) ?? object(request?.body) ?? (headers ? (object(outer.payload) ?? object(outer.data) ?? object(request?.payload)) : null) ?? outer;
  const kind = headerOf(headers, "x-github-event") ?? text(row.headers["x-github-event"]) ?? inferGitHubKind(body);
  if (!kind) return null;
  // Without GitHub's own id, the registry hashes the payload, so both ingress paths still agree. A Nango id would not.
  return { kind, body, deliveryId: headerOf(headers, "x-github-delivery") ?? text(row.headers["x-github-delivery"]) };
}

function githubSource(row: SourceRow & Pick<EnvelopeRow, "native_ids">, payload: unknown): Source | null {
  const source = unwrapGitHub(row, payload);
  if (!source) return null;
  const action = text(source.body.action);
  return {
    provider: "github",
    eventType: action ? `${source.kind}.${action}` : source.kind,
    payload: source.body,
    deliveryId: id(source.deliveryId),
    providerAccountId: id(object(source.body.installation)?.id) ?? id(row.native_ids.installation_id),
  };
}

/**
 * True when the connected Slack app posted this message itself: publishing it
 * would let a chat wake on its own reply. A bot post forwarded without the
 * envelope fields that name the receiving app might be its own, so it counts.
 */
function isOwnSlackPost(envelope: Record<string, unknown>, event: Record<string, unknown>): boolean {
  const appId = text(envelope.api_app_id);
  if (text(event.bot_id) && !appId && !Array.isArray(envelope.authorizations)) return true;
  if (appId && appId === (text(event.app_id) ?? text(object(event.bot_profile)?.app_id))) return true;
  const user = text(event.user);
  return Boolean(user) && Array.isArray(envelope.authorizations)
    && envelope.authorizations.some((a) => isObject(a) && a.is_bot === true && text(a.user_id) === user);
}

function slackSource(row: SourceRow & Pick<EnvelopeRow, "connection_id" | "native_ids" | "received_at">, payload: unknown): Source | null {
  const envelope = providerBody(row, payload);
  if (!envelope || !row.connection_id) return null;
  const event = object(envelope.event) ?? envelope;
  const type = text(event.type);
  if (type !== "message" && type !== "app_mention") return null;
  const subtype = text(event.subtype);
  // Edits and deletions are not new messages.
  if (subtype === "message_changed" || subtype === "message_deleted") return null;
  const channel = text(event.channel);
  const ts = text(event.ts);
  if (!channel || !ts) return null;
  const botId = text(event.bot_id);
  // As in Cloud: other bots' messages count, the app's own and unidentified bots' do not.
  if ((event.is_bot === true && !botId) || isOwnSlackPost(envelope, event)) return null;
  const optional = {
    channelName: text(event.channel_name),
    channel_type: text(event.channel_type),
    user: text(event.user),
    bot_id: botId,
    thread_ts: text(event.thread_ts),
    subtype,
  };
  const eventType = type === "app_mention" ? "app_mention" : "message.created";
  return {
    provider: "slack",
    eventType,
    payload: {
      channel,
      ts,
      text: typeof event.text === "string" ? event.text : "",
      ...Object.fromEntries(Object.entries(optional).filter(([, value]) => value !== null)),
      _webhook: { eventType, receivedAt: new Date(row.received_at).toISOString() },
    },
    deliveryId: id(envelope.event_id),
    providerAccountId: id(envelope.team_id) ?? id(row.native_ids.team_id),
  };
}

function sourceFrom(row: Parameters<typeof slackSource>[0], payload: unknown): Source | null {
  switch (providerFamily(row.provider)) {
    case "github":
      return githubSource(row, payload);
    case "slack":
      return slackSource(row, payload);
    default:
      return null;
  }
}

/** How `@relayfile/mcp-events` words its own refusals: a size limit (RangeError) or a reserved field (TypeError). */
const PACKAGE_REFUSAL = /^(?:fields|detail|MCP event detail metadata exceeds its budget): /;

/** An event no retry can make acceptable. Names it, so an operator can find it. */
export class McpEventRefusedError extends TerminalHandlerError {
  constructor(code: string, readonly event: { name: string; sourceId: string | null }, reason: string) {
    super(code, null, reason);
  }
}

/**
 * The MCP events one webhook carries: none, or usually one. Built again on each
 * attempt from the stored webhook, so a retry after an upgrade uses the new
 * catalogue. Its `sourceId` does not change.
 */
export async function mcpProviderEventsFrom(
  row: Parameters<typeof slackSource>[0],
  workspaceId: string,
  payload: unknown,
): Promise<McpProviderEvent[]> {
  const source = sourceFrom(row, payload);
  if (!source) return [];
  const events: McpProviderEvent[] = [];
  for (const entry of MCP_EVENT_REGISTRY.list()) {
    if (entry.providerId !== source.provider || !entry.sourceWebhookTypes.some((type) => type === source.eventType || type === family(source.eventType))) continue;
    let sourceId: string | null = null;
    try {
      // The connection is the binding's, whichever route the webhook took, so both routes give a Slack message one identity.
      const occurrence = await entry.declaration.normalize({ workspaceId, connectionId: row.connection_id, eventType: source.eventType, payload: source.payload, deliveryId: source.deliveryId });
      if (!occurrence) continue;
      ({ sourceId } = occurrence);
      const { fields, recordRef, truncated } = entry.projectFields(occurrence.data, occurrence);
      const detail = entry.declaration.detail(occurrence);
      const limit = exceededMcpEventDetailLimit(detail);
      if (limit) throw new RangeError(limit);
      events.push({
        version: 2,
        catalogVersion: MCP_EVENT_CATALOG_VERSION,
        name: entry.name,
        provider: entry.providerId,
        workspaceId,
        sourceId,
        ...(source.providerAccountId ? { providerAccountId: source.providerAccountId } : {}),
        // Only here: some normalizers would use a timestamp passed to them in place of the provider's own.
        occurredAt: (occurrence.occurredAt ?? new Date(row.received_at)).toISOString(),
        fields,
        summary: entry.declaration.summarize(occurrence),
        ...(truncated ? { truncated: true as const } : {}),
        detail,
        ...(recordRef ? { recordRef } : {}),
      });
    } catch (error) {
      // Any other error, a bug included, is retried and then archived, so it can be replayed once fixed.
      if (!(error instanceof Error) || !PACKAGE_REFUSAL.test(error.message)) throw error;
      if (error instanceof RangeError) throw new McpEventRefusedError("mcp_event_too_large", { name: entry.name, sourceId }, error.message);
      if (error instanceof TypeError) throw new McpEventRefusedError("mcp_event_invalid", { name: entry.name, sourceId }, error.message);
      throw error;
    }
  }
  return events;
}
