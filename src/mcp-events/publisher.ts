import type { EnvelopeHandler } from "../consumer/envelope-handler.ts";
import { readPayload } from "../queue/store.ts";
import { parseRetryAfterMs, readBodyHint } from "../relayfile/backpressure.ts";
import { TerminalHandlerError } from "../relayfile/client.ts";
import { isUnverifiedForward, type McpProviderEvent, mcpProviderEventFrom } from "./events.ts";

/** relay-control's internal ingest route (its docs/mcp-oauth.md, "GitHub and Slack events"). */
export const PROVIDER_EVENTS_PATH = "/internal/v1/mcp/events/provider";
/** relay-control refuses larger bodies; checked here so an oversized one is not sent on every attempt. */
export const MAX_EVENT_BYTES = 1024 * 1024;
const ATTEMPT_TIMEOUT_MS = 10_000;

/** relay-control did not take the event, and a later attempt may succeed: normal queue retry, then the DLQ. */
export class McpPublishError extends Error {
  constructor(
    readonly code: string,
    readonly status: number | null,
    readonly reason: string | null,
    readonly retryAfterSeconds: number | null,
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
      if (Buffer.byteLength(body) > MAX_EVENT_BYTES) throw new TerminalHandlerError("mcp_event_too_large", null);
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

/** Handler of the MCP Events consumer: publish the event one `mcp-event` row carries. */
export function publishMcpEvent(client: McpEventsClient): EnvelopeHandler {
  return async (row, ctx) => {
    if (!row.workspace_id) throw new TerminalHandlerError("mcp_event_without_workspace", null);
    const payload = await readPayload(ctx.db, row, ctx.config.PAYLOAD_READ_TIMEOUT_MS);
    // relay-control trusts this service for provider verification, so an unproven event stops here.
    if (isUnverifiedForward(row, payload)) throw new TerminalHandlerError("mcp_event_unverified", null);
    const event = mcpProviderEventFrom(row, row.workspace_id, payload);
    if (!event) return { type: "ack", reason: "mcp_event_not_applicable" };
    const started = Date.now();
    try {
      const result = await client.publish(event, ctx.signal);
      ctx.metrics.inc("mcp_events_published_total", { name: event.name });
      return { type: "ack", reason: "mcp_event_published", mcpEvent: event.name, mcpStatus: result.status, mcpDeliveriesQueued: result.queued };
    } finally {
      ctx.metrics.observe("mcp_events_request_seconds", (Date.now() - started) / 1000, { name: event.name });
    }
  };
}
