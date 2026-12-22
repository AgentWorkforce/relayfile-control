import { providerFamily } from "../envelope/classify.ts";
import type { EnvelopeRow } from "../envelope/model.ts";

/**
 * The provider events relay-control's MCP Events endpoint accepts, built from
 * one verified, workspace-resolved webhook envelope. relay-control owns the
 * event semantics (filters, summaries, dedupe identity); this only unwraps the
 * transport and picks the event name. Shapes: relay-control
 * src/mcp/chatgpt-events/provider-ingest.ts.
 */
export type McpProviderEvent =
  | { workspaceId: string; name: "github.pull_request"; eventType: string; payload: Record<string, unknown>; deliveryId?: string }
  | { workspaceId: string; name: "slack.message.created"; connectionId: string; record: Record<string, unknown>; deliveryId?: string };

/** `ingress`, not `kind`, tells a Nango envelope from a direct one: the queued row to publish has its own kind. */
type SourceRow = Pick<EnvelopeRow, "ingress" | "provider" | "headers">;

const GITHUB_KINDS = new Set(["pull_request", "pull_request_review", "pull_request_review_comment", "issue_comment"]);
const SLACK_KINDS = new Set(["message", "app_mention"]);

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}
const object = (v: unknown): Record<string, unknown> | null => (isObject(v) ? v : null);
const text = (v: unknown): string | null => (typeof v === "string" && v.trim() ? v.trim() : null);

/** relay-control bounds delivery ids at 256 characters and dedupes without one. */
const delivery = (id: string | null): { deliveryId?: string } => (id && id.length <= 256 ? { deliveryId: id } : {});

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
  if (isObject(body.issue)) return isObject(body.comment) ? "issue_comment" : "issues";
  return null;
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
  // Without GitHub's own id, relay-control hashes the payload, so both ingress paths still agree. A Nango id would not.
  return { kind, body, deliveryId: headerOf(headers, "x-github-delivery") ?? text(row.headers["x-github-delivery"]) };
}

function githubEvent(row: SourceRow, workspaceId: string, payload: unknown): McpProviderEvent | null {
  const source = unwrapGitHub(row, payload);
  if (!source || !GITHUB_KINDS.has(source.kind)) return null;
  // GitHub delivers a pull request's conversation comments as issue comments.
  if (source.kind === "issue_comment" && !isObject(object(source.body.issue)?.pull_request)) return null;
  const action = text(source.body.action);
  return {
    workspaceId,
    name: "github.pull_request",
    eventType: action ? `${source.kind}.${action}` : source.kind,
    payload: source.body,
    ...delivery(source.deliveryId),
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

function slackEvent(row: SourceRow & Pick<EnvelopeRow, "connection_id" | "received_at">, workspaceId: string, payload: unknown): McpProviderEvent | null {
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
  return {
    workspaceId,
    name: "slack.message.created",
    connectionId: row.connection_id,
    record: {
      channel,
      ts,
      text: typeof event.text === "string" ? event.text : "",
      ...Object.fromEntries(Object.entries(optional).filter(([, value]) => value !== null)),
      _webhook: { eventType: type === "app_mention" ? "app_mention" : "message.created", receivedAt: new Date(row.received_at).toISOString() },
    },
    ...delivery(text(envelope.event_id)),
  };
}

/** The MCP event one envelope carries, or null when it carries none. */
export function mcpProviderEventFrom(
  row: SourceRow & Pick<EnvelopeRow, "connection_id" | "received_at">,
  workspaceId: string,
  payload: unknown,
): McpProviderEvent | null {
  switch (providerFamily(row.provider)) {
    case "github":
      return githubEvent(row, workspaceId, payload);
    case "slack":
      return slackEvent(row, workspaceId, payload);
    default:
      return null;
  }
}
