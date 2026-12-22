import { createServer, type Server } from "node:http";
import { createApp } from "./app.ts";
import { loadConfig, parseListen, redactedConfig } from "./config.ts";
import { Consumer } from "./consumer/consumer.ts";
import { Sweeper } from "./consumer/sweeper.ts";
import { pgDb } from "./db/db.ts";
import { migrate } from "./db/migrate.ts";
import { RefreshingEntitlement } from "./entitlement/entitlement.ts";
import { jsonLogger } from "./observability/log.ts";
import { RelayfileClient } from "./relayfile/client.ts";
import { httpMcpEventsClient, publishMcpEvent } from "./mcp-events/publisher.ts";
import { buildFlows } from "./flows/wiring.ts";

async function main(): Promise<void> {
  const logger = jsonLogger();
  const config = loadConfig();
  if (!config.DATABASE_URL) throw new Error("DATABASE_URL is required");
  logger.event("starting", { area: "server", config: redactedConfig(config) });

  const db = pgDb(config.DATABASE_URL, { max: config.DATABASE_POOL_MAX, statementTimeoutMs: config.DATABASE_STATEMENT_TIMEOUT_MS });
  if (config.MIGRATE_ON_START) {
    const applied = await migrate(db);
    logger.event("migrated", { area: "server", applied });
  }

  const entitlement = new RefreshingEntitlement({
    ...(config.RELAYCONTROL_BASE_URL ? { relaycontrolBaseUrl: config.RELAYCONTROL_BASE_URL } : {}),
    ...(config.RELAYCONTROL_SERVICE_TOKEN ? { serviceToken: config.RELAYCONTROL_SERVICE_TOKEN } : {}),
    ...(config.RELAYCONTROL_LICENSE_DOC ? { licenseDocument: config.RELAYCONTROL_LICENSE_DOC } : {}),
    ...(config.RELAYCONTROL_LICENSE_FILE ? { licenseFile: config.RELAYCONTROL_LICENSE_FILE } : {}),
    ...(config.RELAYCONTROL_LICENSE_PUBLIC_KEY ? { publicKey: config.RELAYCONTROL_LICENSE_PUBLIC_KEY } : {}),
    graceSeconds: config.ENTITLEMENT_GRACE_SECONDS,
  });
  const logEntitlement = async () => {
    const s = await entitlement.refresh();
    logger.event("entitlement", { area: "entitlement", entitled: s.entitled, source: s.source, reason: s.reason });
  };
  await logEntitlement();
  const entitlementTimer = setInterval(() => void logEntitlement().catch(() => undefined), config.ENTITLEMENT_REFRESH_SECONDS * 1000);

  // Flows serve on the public listener of every role (README "Flows API").
  const flows = config.FLOWS_ENABLED ? buildFlows(config, db, logger) : null;
  const app = createApp({ config, db, logger, entitlement, ...(flows ? { flows: flows.deps } : {}) });
  flows?.outbox.start();
  let approvalDrain: Promise<void> | undefined;
  const approvalTimer = flows?.deps.store.providerIntegrations ? setInterval(() => {
    if (!approvalDrain) approvalDrain = flows.deps.store.providerIntegrations!.drain()
      .catch(error => logger.event("flow_approval_retry", { errorName: error instanceof Error ? error.name : "unknown" }))
      .finally(() => { approvalDrain = undefined; });
  }, 2000) : null;
  const servers: Server[] = [];
  const listen = (handler: Parameters<typeof createServer>[1], address: string, name: string) => {
    const { host, port } = parseListen(address);
    const server = createServer({ requestTimeout: 60_000, headersTimeout: 15_000 }, handler);
    server.listen(port, host, () => logger.event("listening", { area: "server", name, host, port }));
    servers.push(server);
  };
  listen(app.publicHandler, config.LISTEN, "public");
  listen(app.adminHandler, config.ADMIN_LISTEN, "admin");

  let consumer: Consumer | null = null;
  let mcpPublisher: Consumer | null = null;
  let sweeper: Sweeper | null = null;
  if (config.ROLE !== "ingress") {
    // A consumer without the Relayfile secret would claim and dead-letter every envelope.
    if (!config.RELAYFILE_INTERNAL_HMAC_SECRET) throw new Error("RELAYFILE_INTERNAL_HMAC_SECRET is required for ROLE=consumer|all");
    // Deliveries are then acknowledged without a file write, except for bindings that name their own server.
    if (!config.RELAYFILE_BASE_URL) logger.event("relayfile_not_configured", { area: "server", missing: "RELAYFILE_BASE_URL" });
    const relayfile = new RelayfileClient({ hmacSecret: config.RELAYFILE_INTERNAL_HMAC_SECRET, retry503: config.RELAYFILE_BACKPRESSURE_RETRY_503 });
    const mcpToken = config.SELFHOST_MCP_PROVIDER_EVENTS_TOKEN;
    const mcpClient = mcpToken && config.RELAYCONTROL_BASE_URL ? httpMcpEventsClient({ baseUrl: config.RELAYCONTROL_BASE_URL, token: mcpToken }) : null;
    logger.event("mcp_events_publisher", {
      area: "mcp-events",
      enabled: mcpClient !== null,
      ...(mcpClient ? {} : { missing: mcpToken ? "RELAYCONTROL_BASE_URL" : "SELFHOST_MCP_PROVIDER_EVENTS_TOKEN" }),
    });
    if (mcpClient) {
      mcpPublisher = new Consumer({ db, config, logger, metrics: app.metrics, entitlement, cooldowns: app.cooldowns, relayfile: null,
        queue: "mcp-events", concurrency: config.MCP_EVENTS_CONCURRENCY, handler: publishMcpEvent(mcpClient) });
      mcpPublisher.start();
    }
    consumer = new Consumer({ db, config, logger, metrics: app.metrics, entitlement, cooldowns: app.cooldowns, relayfile, mcpEvents: mcpClient !== null,
      ...(flows?.deps.store.providerIntegrations ? { onSlackEvent: async input => { await flows.deps.store.providerIntegrations!.ingestSlack(input); } } : {}),
    });
    sweeper = new Sweeper({ db, config, logger, metrics: app.metrics, cooldowns: app.cooldowns, depth: app.depth });
    consumer.start();
    sweeper.start();
  }

  const shutdown = async (signal: string) => {
    logger.event("stopping", { area: "server", signal });
    clearInterval(entitlementTimer);
    if (approvalTimer) clearInterval(approvalTimer);
    sweeper?.stop();
    await Promise.all(servers.map((s) => new Promise<void>((resolve) => s.close(() => resolve()))));
    await Promise.all([consumer?.stop(), mcpPublisher?.stop()]);
    await flows?.outbox.stop();
    await approvalDrain;
    await db.close();
    process.exit(0);
  };
  process.once("SIGTERM", () => void shutdown("SIGTERM"));
  process.once("SIGINT", () => void shutdown("SIGINT"));
}

main().catch((error) => {
  process.stderr.write(`fatal: ${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
});
