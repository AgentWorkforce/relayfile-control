-- MCP Events publisher lane (docs/mcp-events-publisher.md). A provider event to
-- publish to relay-control is a child row of its webhook envelope, so leases,
-- retry, DLQ preservation, archive, replay and retention are the queue's own.
-- NOT VALID: this only widens the check, so existing rows already satisfy it.
ALTER TABLE webhook_envelopes DROP CONSTRAINT webhook_envelopes_kind_check;
ALTER TABLE webhook_envelopes ADD CONSTRAINT webhook_envelopes_kind_check
  CHECK (kind IN ('nango-forward','nango-sync','nango-auth','provider-webhook','hookdeck-raw','mcp-event')) NOT VALID;
