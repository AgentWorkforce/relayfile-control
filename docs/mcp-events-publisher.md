# MCP Events publisher

A ChatGPT chat connected to a self-hosted relay-control can subscribe to
provider events ("wake me when PR 12 gets a review"). relay-control matches
subscriptions and signs the callbacks, but it does not receive provider
webhooks. This service does. The publisher sends each verified,
workspace-resolved event to relay-control's
`POST /internal/v1/mcp/events/provider`.

```
GitHub / Slack / Nango ──▶ ingress (signature) ──▶ queue ──▶ Relayfile write
                                                     └─▶ mcp-event row ──▶ relay-control ──▶ chat
```

| Event | Published from |
|---|---|
| `github.pull_request` | `pull_request`, `pull_request_review`, `pull_request_review_comment`, and `issue_comment` on a pull request |
| `github.issue` | `issues`, and `issue_comment` on a plain issue |
| `github.branch` | `push` to a branch (created, updated or deleted); not tags |
| `github.workflow_run` | `workflow_run`, once a run has completed; not requested or in progress |
| `slack.message.created` | `message` and `app_mention`; not edits, deletions, the app's own posts, bots without an identity, or bot posts forwarded without Slack's outer envelope |

Provider webhooks drive everything. Nothing polls a provider.

What an event is (its name, fields, summary, size limits and dedupe identity)
comes from the shared `@relayfile/mcp-events` package, pinned to one exact
version. relay-control uses the same package. This service adds only the
transport: it unwraps the webhook, leaves out the Slack app's own posts, and
sends relay-control's version 2 envelope (its `docs/mcp-oauth.md`). The envelope
is built again on each attempt from the stored webhook, so a retry after an
upgrade uses the new catalogue and keeps the same `sourceId`.

A new GitHub event in the package usually needs only a new pin here. A GitHub
event forwarded without its `x-github-event` header is recognised from its body,
so a new kind also needs a rule for that. Deploy relay-control with the event
first.

For a workflow run, `headSha` is the commit GitHub reports for the run, which is
not always the one a job checked out. The envelope's `recordRef.id` names the run
attempt. Two deliveries can describe one attempt, and an older attempt can arrive
after a newer one, so check both values before acting on a result.

## Restrict GitHub intake before storage

For an installation covering more repositories than the service should retain,
set `GITHUB_WEBHOOK_REPOSITORY_IDS` on **every ingress replica**. Use immutable
positive numeric repository IDs. For example, Helm values for two repositories:

```yaml
extraEnv:
  - name: GITHUB_WEBHOOK_REPOSITORY_IDS
    value: "12345,67890"
```

Omission preserves unrestricted intake. An empty value, spaces, duplicates,
noncanonical decimal IDs or unsafe integers fail startup. Verify the image
supports the option and every replica has rolled out before opening the route.
Close the route before rolling back to an older image. Existing queue rows,
archives and retention policy are unchanged.

Use GitHub's direct signed route or its `/cloud` alias. After signature and
JSON validation, only a numeric top-level `repository.id` in the list is
eligible for normal binding and queue checks. Repository names, installation
IDs and nested references such as a fork in a pull request cannot qualify a
delivery. The complete payload of an admitted event can still reference a fork.
This applies to all GitHub events, even with the MCP publisher disabled.

Missing or unlisted repositories, installation-wide events, ambiguous wrappers
and GitHub forwards on Nango or Hookdeck receive HTTP 202 with
`dropped: true` and `reason: "github_repository_filtered"` before any binding
lookup or durable write. The filter recognizes forwards by GitHub provider
family or paired `x-github-event` and `x-github-delivery` headers on the HTTP
request or in a supported request wrapper, even with a custom provider label.
Use only the direct route for GitHub. A mislabeled forward lacking both signals
cannot be distinguished from another provider. Monitor `ingest_dropped_total` with that reason.
Verify a permitted delivery returns `queue: "webhook-events"` on first receipt.
HTTP 202 alone is insufficient. Other provider families keep their usual rules.

## Which route each deployment uses

| Deployment | GitHub | Slack |
|---|---|---|
| Self-host or enterprise-hosted (relay-control uses the customer's own OAuth apps, not Nango) | direct: `/api/v1/webhooks/github` | direct: `/api/v1/webhooks/slack` |
| A deployment that adds its own Nango environment (optional) | direct, even when Nango holds the connection | direct, or Nango: `/api/v1/webhooks/nango` |
| Agent Relay Cloud | not this service; Cloud has its own ingest | not this service |

**Notion is not supported on self-hosted relay-control for now**, directly or
through Nango: no Notion event is published to chats. Jira is not supported
either. A self-hosted deployment needs no Nango environment. Linear has a direct route (`/api/v1/webhooks/linear`), but only
its Relayfile write happens: no Linear event is published to chats.

**Use the direct GitHub route even with Nango.** Nango cannot check GitHub App
webhook signatures: it rejects them unless **Allow unverified webhooks** is on,
and then flags each forward as unverified
([Nango: unverified webhooks](https://nango.dev/docs/guides/triggers/webhook-forwarding)).
The publisher refuses flagged forwards (`mcp_event_unverified`), because anyone
who learns the Nango webhook URL could have written them.

Send each provider through one route. If both deliver the same GitHub event,
relay-control still wakes the chat once.

## Setup

Creating secrets and changing provider or deployment settings needs the
operator's approval.

### 1. relay-control

1. Deploy a build that accepts version 2 envelopes before this service sends
   them. Release 0.5.69 does. One that knows only the older shapes answers 400,
   and those events are dropped.
2. Set `SELFHOST_MCP_EVENTS=on` and `SELFHOST_MCP_EVENTS_PUMP=on`, with hosted
   OAuth working.
3. Set `SELFHOST_MCP_PROVIDER_EVENTS_TOKEN` (or `_FILE`) to a new random value
   of at least 32 bytes, used for nothing else. Without it the endpoint is 404.

### 2. relayfile-control

Upgrade every replica before setting the token: an older replica would treat a
queued event as a webhook. Migration `0005` must be applied.

| Variable | Value |
|---|---|
| `SELFHOST_MCP_PROVIDER_EVENTS_TOKEN` (or `_FILE`) | the same value as on relay-control |
| `RELAYCONTROL_BASE_URL` | relay-control's internal origin, with no path (a path is refused at startup) |
| `MCP_EVENTS_CONCURRENCY` | optional, default 2: publisher slots, separate from `CONSUMER_CONCURRENCY` |
| `GITHUB_WEBHOOK_SECRET` | the GitHub App's webhook secret |
| `SLACK_SIGNING_SECRET` | the Slack app's signing secret (direct route) |
| `NANGO_WEBHOOK_SECRET` | Nango's webhook signing key, not its API key (Nango route) |

The publisher is off unless the first two are both set. At startup the
`mcp_events_publisher` log line says `enabled`, or names the `missing` one. It
runs with the consumer (`ROLE=all` or `consumer`).

Two secrets are shared with relay-control when both features are used:
`SELFHOST_MCP_PROVIDER_EVENTS_TOKEN` (this publisher) and
`RELAYFILE_CONTROL_BROKER_SECRET` (Flows). They must differ. Only the first is
needed here.

**Publish the webhook paths.** GitHub and Slack must reach
`https://<ingress host>/api/v1/webhooks/github` and `/slack` (`/nango` too if
used) from the internet. With the AgentWorkforce/infra charts, list the
providers in one place:

- shared EKS load balancer: `eksIngress.flows.webhooks: [github, slack]`
  (`agent-relay` chart 0.7.155 or later), or
  `EKS_ALB_RELAYFILE_CONTROL_WEBHOOKS=github,slack` for `eks-alb-ingress.sh`;
- this service's own Ingress: `ingress.webhooks: [github, slack]`
  (`relayfile-control` chart 0.2.0 or later).

Both also route the `/cloud/api/v1/webhooks/…` form, which this service treats
the same. Older charts route only the Flows paths. There, or without the charts, add a
rule for the exact webhook paths to port 3100. Allow the load balancer in
`networkPolicy.ingressFrom`. A login proxy such as Cloudflare Access must not
cover these paths: each request is authenticated by its signature. Do not
publish the admin listener (3101). An unsigned `POST` should answer
`401 {"error":"invalid_signature"}`; a 404 or a login redirect means the route
is wrong, and `503 ingress_not_configured` means the secret is unset.

### 3. GitHub App

This must be a GitHub App. The OAuth app relay-control uses to connect GitHub
sends no webhooks, and a plain repository webhook carries no installation id to
match a binding with. The App can exist only for webhooks.

On the App's settings page:

- **Webhook**: Active. URL `https://<ingress host>/api/v1/webhooks/github`.
  Secret: the value of `GITHUB_WEBHOOK_SECRET`.
- **Repository permissions**: Pull requests, read; Issues, read (GitHub sends
  pull request conversation comments as issue comments); Contents, read (for
  branches); Actions, read (for workflow runs).
- **Subscribe to events**: Pull request, Pull request review, Pull request
  review comment, Issue comment, Issues, Push, Workflow run. Leave out Issues,
  Push or Workflow run if no chat needs `github.issue`, `github.branch` or
  `github.workflow_run`.
- Install the App on the repositories. Owners of existing installations must
  accept added permissions.

A GitHub App has one webhook URL. Repointing an App that already serves Nango
or Cloud takes its events away from them.

### Restrict Slack intake before storage

For a dedicated direct Slack deployment, first verify each channel is public
in the approved workspace. Set the same literal pairs on every ingress replica
and every Flows-enabled process sharing its database, including standalone
consumers. Every Flows-enabled role can claim approval deliveries. Stop old
writers before switching policies, verify all roles agree and only then
route traffic. Do not run mixed policies during rollout or rollback.
This example uses synthetic IDs.

```yaml
- name: SLACK_WEBHOOK_PUBLIC_CHANNELS
  value: "T0123456789:C0123456789,T9999999999:C9999999999"
```

Omitting this setting preserves the existing intake policy. Empty, duplicate
or malformed lists fail startup. The filter applies to the whole deployment.
It accepts signed public channel messages, thread replies
and app mentions only when the signed event explicitly includes
`channel_type: channel` and the exact team and channel pair. A C prefix
alone does not prove visibility. A mention without that field is dropped,
even for a listed channel. Check actual payloads before relying on mentions.
Signed URL verification still works. Forwarding wrappers can obscure the
upstream provider. Startup refuses any configured NANGO_WEBHOOK_SECRET,
HOOKDECK_WEBHOOK_SECRET or DROPBOX_APP_SECRET with this option. Use only on
a dedicated deployment without forwarding routes. Leave existing shared
forwarders alone. Direct GitHub and Linear webhooks are unaffected.

Scoped intake cannot carry Slack approval DMs or reactions. Before enabling it,
drain outstanding Slack approval questions and ambiguous posts, stop old
writers and verify no workflow still needs that route. Do not enable it on
a deployment that must offer Slack approvals. New questions fail visibly
before posting with `slack_approval_ingress_restricted`. The delivery retry
endpoint refuses requeue until a compatible route is restored. Existing
ambiguous deliveries remain lookup-only.

Use only public channel history and app mention scopes with message.channels
and app_mention. Omit private channel, DM and group message scopes and events
from the broader setup below. Limit bot membership to approved channels.
Bind the team to the intended workspace and use the corresponding connection
and channel filters in Control. No subscription is created by this setting.
Before opening access, send a signed synthetic event for a channel outside
the approved pairs. Verify that the exported counter
`relayfile_control_ingest_dropped_total{ingress="slack",reason="slack_channel_filtered"}`
increments. The first matching drop creates the series.
A filtered request receives HTTP 202 without a queue entry or delivery claim.
Removing a pair affects future ingress only. Disable the matching subscription
and reconcile existing queued events separately.

### 4. Slack app

On the app's settings page (`api.slack.com/apps`):

- **OAuth & Permissions**, bot scopes: `channels:history` (public channels),
  `groups:history` (private channels), `im:history` (direct messages),
  `app_mentions:read` (mentions). Reinstall the app after adding scopes.
- **Event Subscriptions**: on. Request URL: `https://<ingress host>/api/v1/webhooks/slack`,
  or the integration's webhook URL from Nango. Slack verifies the direct URL
  at once, so set `SLACK_SIGNING_SECRET` first.
- **Subscribe to bot events**: `message.channels`, `message.groups`,
  `message.im`, `app_mention`.
- Invite the bot to each channel a chat will subscribe to.

### 5. Nango (only if Slack goes through it)

- **Environment Settings > Webhook URLs**: `https://<ingress host>/api/v1/webhooks/nango`.
- **Environment Settings > Webhooks > Signing key**: the value of
  `NANGO_WEBHOOK_SECRET`. During a rotation list both keys, separated by a comma.
- On the Slack integration, set the webhook secret (Slack's signing secret) so
  Nango verifies what it forwards, and leave **Allow unverified webhooks** off.
- **Integrations > Slack > Webhooks**: copy this URL into Slack's Request URL.

Nango sends every integration's webhooks to the environment's URL. Only Slack
messages and the GitHub events above are published.

### 6. Bindings

A binding maps a provider connection to a workspace. Without one a delivery is
acknowledged and ignored. Import each on the internal admin listener:

```sh
curl -fsS -X POST http://127.0.0.1:3101/api/v1/admin/bindings \
  -H "Authorization: Bearer $RELAYFILE_CONTROL_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"workspaceId":"rw_0a1b2c3d","provider":"github","connectionId":"github-acme","nativeIds":{"installation_id":"12345678"}}'

curl -fsS -X POST http://127.0.0.1:3101/api/v1/admin/bindings \
  -H "Authorization: Bearer $RELAYFILE_CONTROL_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"workspaceId":"rw_0a1b2c3d","provider":"slack","connectionId":"slack-acme","nativeIds":{"team_id":"T0123456"}}'
```

- `workspaceId` must start with `rw_`. For a workspace imported from Cloud, use
  its Cloud id (`workspaces.cloud_relay_workspace_id` in relay-control). For one
  created on this installation, use `rw_` followed by relay-control's workspace
  id, for example `rw_7d9f0c52-3b1e-4c1a-9a55-0e6f4b8a2c11`; this needs a build
  with AgentWorkforce/relay-control#595. An id relay-control does not know, or
  that matches two workspaces, drops the event.
- `nativeIds` is what the direct routes match: the GitHub installation id, the
  Slack team id. With Nango, `connectionId` must be Nango's connection id.
- One GitHub installation bound to several workspaces is published to each. A
  Slack team should have one binding: only the first one found is used.

## Check that it works

1. In ChatGPT, subscribe the chat to a pull request or a Slack channel **id**.
2. Comment on the pull request, or post in the channel.
3. The consumer logs `consume_outcome` with `kind: "mcp-event"`,
   `reason: "mcp_event_published"` and `mcpDeliveriesQueued: 1`. A count of 0
   means relay-control took the event but no active subscription matched.
4. The chat wakes.

Slack webhooks carry no channel name, and this service has no Slack token to
look one up, so subscribe with the channel id (`C…`).

## Failures

An event waits in its own lane (`mcp:<workspace>`), claimed only by the
publisher's slots and left out of the ingress admission gate. relay-control
being slow or down cannot delay or fail a Relayfile write or refuse a webhook.

| relay-control's answer | What happens |
|---|---|
| 2xx | done |
| 400, 413, 422, 404 `workspace_not_found`, or an event over a size limit (checked before sending) | dropped (`ack_terminal`): a retry cannot succeed. `mcp_event_refused` logs the event's name, `sourceId` and reason |
| 401, 403, 404 (endpoint off) | `mcp_events_misconfigured`: retried |
| 409 `unknown_event`: its event catalogue is older than this service's | `mcp_events_unknown_event`: retried for 24 hours from receipt, whatever `MAX_ATTEMPTS` is. Logged once per event name. Upgrade relay-control within that time |
| 429, 5xx, timeout, network, anything else | retried |

Retries use the queue's schedule: 60 s doubling to 15 minutes, never sooner
than `Retry-After`, `MAX_ATTEMPTS` per cycle, then
`DLQ_MAX_PRESERVATION_CYCLES` more cycles, then the archive. The 24-hour rule
covers only `unknown_event`: if relay-control is also unreachable or answers
5xx during its upgrade, an event that has used up `MAX_ATTEMPTS` goes through
those cycles instead. After fixing the cause, replay archived events with `POST
/api/v1/admin/dlq/replay {"ids": [...]}`; `GET /api/v1/admin/dlq` lists them.
relay-control delivers an event once for 7 days. The archive keeps events
longer (14 days by default), so replaying one older than 7 days can wake a chat
a second time.

An event's time is the provider's. If the webhook gives none, as for a created
or deleted branch or a deleted issue or comment, it is when the webhook first
arrived, and stays the same for retries and replays. If GitHub redelivers a
webhook after its stored copy has been cleaned up
(`ENVELOPE_RETENTION_SECONDS`), the event gets a new arrival time but keeps its
`sourceId`.

A workspace with `LANE_MAX_QUEUED` waiting events sheds further ones. Shed
events, and ones the database refused, are logged as `mcp_event_not_queued`
and are not retried.

Metrics (prefix `relayfile_control_`): `mcp_events_queued`,
`mcp_events_enqueue_total{provider,outcome}`, `mcp_events_published_total{name}`,
`mcp_events_unknown_event_total{name}` (once per name, not per attempt),
`mcp_events_request_seconds{name}`, and `consume_total{queue="mcp-events"}`.

To turn it off, unset the token and restart. Events already waiting stay
queued and are published if it is turned on again.

**Rolling back to an image without the publisher.** An older image would send a
waiting MCP event to Relayfile as if it were a webhook, so drain first:

1. Wait until this returns 0:
   `SELECT count(*) FROM webhook_envelopes WHERE kind = 'mcp-event' AND state <> 'done'`.
2. Unset the token, restart every replica, and run the query again. If an event
   arrived in between, set the token back and repeat.
3. Deploy the older image. Do not replay archived `mcp-event` rows with it.
