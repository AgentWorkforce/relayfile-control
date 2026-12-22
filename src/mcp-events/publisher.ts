import type { EnvelopeHandler, HandlerContext } from "../consumer/envelope-handler.ts";
import { readPayload } from "../queue/store.ts";
import { parseRetryAfterMs, readBodyHint } from "../relayfile/backpressure.ts";
import { TerminalHandlerError } from "../relayfile/client.ts";
import { isUnverifiedForward, McpEventRefusedError, type McpProviderEvent, mcpProviderEventsFrom } from "./events.ts";

/** relay-control's internal ingest route (its docs/mcp-oauth.md, "GitHub and Slack events"). */
export const PROVIDER_EVENTS_PATH = "/internal/v1/mcp/events/provider";
/** relay-control refuses larger bodies; checked here so an oversized one is not sent on every attempt. */
export const MAX_EVENT_BYTES = 1024 * 1024;
const ATTEMPT_TIMEOUT_MS = 10_000;
/** How long an event relay-control does not know yet is kept trying, from its receipt: long enough to upgrade relay-control. */
export const UNKNOWN_EVENT_RETRY_MS = 24 * 60 * 60 * 1000;

/** relay-control did not take the event, and a later attempt may succeed: normal queue retry, then the DLQ. */
export class McpPublishError extends Error {
  constructor(
    readonly code: string,
    readonly status: number | null,
    readonly reason: string | null,
    readonly retryAfterSeconds: number | null,
    /** Retry for this long after the event was received, however many attempts that takes. */
    readonly retryWindowMs = 0,
  ) {
    super(code);
    this.name = "McpPublishError";
  }
}

export type McpEventsClient = { publish(event: McpProviderEvent, signal: AbortSignal): Promise<{ status: number; queued: number | null }> };

export function httpMcpEventsClient(opts: { baseUrl: string; token: string; fetch?: typeof fetch }): McpEventsClient {
  const url = new URL(PROVIDER_EVENTS_PATH, opts.baseUrl).toString();
  const fetchImpl = opts.fetch ?? fetch;
  return {
    async publish(event, signal) {
      const body = JSON.stringify(event);
      if (Buffer.byteLength(body) > MAX_EVENT_BYTES) throw new McpEventRefusedError("mcp_event_too_large", event, `body: ${MAX_EVENT_BYTES} bytes`);
      let response: Response;
      try {
        response = await fetchImpl(url, {
          method: "POST",
          headers: { authorization: `Bearer ${opts.token}`, "content-type": "application/json" },
          body,
          redirect: "manual",
          signal: AbortSignal.any([signal, AbortSignal.timeout(ATTEMPT_TIMEOUT_MS)]),
        });
      } catch {
        // The cause is not kept: a fetch error can name the internal URL.
        throw new McpPublishError("mcp_events_unreachable", null, null, null);
      }
      const { status } = response;
      if (status >= 200 && status < 300) return { status, queued: await queuedCount(response) };
      const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"), Date.now());
      const hint = await readBodyHint(response);
      await response.body?.cancel().catch(() => undefined);
      // The event itself is refused, or its workspace is unknown there (so nobody there can be subscribed).
      if (status === 400 || status === 413 || status === 422 || (status === 404 && hint.reason === "workspace_not_found")) {
        throw new TerminalHandlerError(`mcp_events_rejected_${status}`, status, hint.reason);
      }
      // relay-control runs an older event catalogue: keep the event until it is upgraded.
      const unknownEvent = status === 409 && hint.reason === "unknown_event";
      // 401/403 (token mismatch) and 404 (endpoint off) are configuration: keep the event until an operator fixes it.
      throw new McpPublishError(
        unknownEvent ? "mcp_events_unknown_event" : status === 401 || status === 403 || status === 404 ? "mcp_events_misconfigured" : "mcp_events_unavailable",
        status,
        hint.reason,
        retryAfterMs !== null ? Math.ceil(retryAfterMs / 1000) : hint.retryAfterSeconds,
        unknownEvent ? UNKNOWN_EVENT_RETRY_MS : 0,
      );
    },
  };
}

async function queuedCount(response: Response): Promise<number | null> {
  try {
    const body = (await response.json()) as { queued?: unknown };
    return typeof body.queued === "number" ? body.queued : null;
  } catch {
    return null; // Accepted either way.
  }
}

/** Handler of the MCP Events consumer: publish what one `mcp-event` row carries. */
export function publishMcpEvent(client: McpEventsClient): EnvelopeHandler {
  /** Names relay-control has refused as unknown, so each is reported once and not on every retry. */
  const unknown = new Set<string>();

  const publish = async (event: McpProviderEvent, requestId: string, ctx: HandlerContext) => {
    const started = Date.now();
    try {
      const result = await client.publish(event, ctx.signal);
      unknown.delete(event.name);
      ctx.metrics.inc("mcp_events_published_total", { name: event.name });
      return result;
    } catch (error) {
      if (error instanceof McpPublishError && error.code === "mcp_events_unknown_event" && !unknown.has(event.name)) {
        unknown.add(event.name);
        ctx.metrics.inc("mcp_events_unknown_event_total", { name: event.name });
        ctx.logger.event("mcp_events_unknown_event", { area: "mcp-events", requestId, name: event.name, catalogVersion: event.catalogVersion });
      }
      throw error;
    } finally {
      ctx.metrics.observe("mcp_events_request_seconds", (Date.now() - started) / 1000, { name: event.name });
    }
  };

  return async (row, ctx) => {
    if (!row.workspace_id) throw new TerminalHandlerError("mcp_event_without_workspace", null);
    const payload = await readPayload(ctx.db, row, ctx.config.PAYLOAD_READ_TIMEOUT_MS);
    // relay-control trusts this service for provider verification, so an unproven event stops here.
    if (isUnverifiedForward(row, payload)) throw new TerminalHandlerError("mcp_event_unverified", null);
    let event: Pick<McpProviderEvent, "name" | "sourceId"> | undefined;
    try {
      let result = { status: 0, queued: null as number | null };
      // A retry sends every event again: relay-control wakes a chat once per sourceId.
      for (const next of await mcpProviderEventsFrom(row, row.workspace_id, payload)) {
        event = next;
        result = await publish(next, row.request_id, ctx);
      }
      if (!event) return { type: "ack", reason: "mcp_event_not_applicable" };
      return { type: "ack", reason: "mcp_event_published", mcpEvent: event.name, mcpStatus: result.status, mcpDeliveriesQueued: result.queued };
    } catch (error) {
      if (error instanceof McpEventRefusedError) event = error.event;
      if (error instanceof TerminalHandlerError && event) {
        ctx.logger.event("mcp_event_refused", { area: "mcp-events", requestId: row.request_id, name: event.name, sourceId: event.sourceId, code: error.code, reason: error.relayfileReason });
      }
      throw error;
    }
  };
}
