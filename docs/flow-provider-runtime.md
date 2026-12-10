# Repository runs and Slack human answers

This is the Flows consumer of relay-control's canonical provider broker. Deploy
the broker producer first, then this service and a Relay worker advertising
`hostInfo.flowRuntimeV2: true`. Apply the additive Flows migration through the
normal deployment process. Older workers continue to run legacy assignments;
they cannot claim these new assignments. A missing capable worker eventually
reaches the configured queue deadline.

An enrolled worker refreshes its capability on authenticated heartbeat using
`X-Agent-Relay-Flow-Runtime: v2`; upgrades do not require re-enrollment. An absent
header clears the capability. After that loss, queued v2 work remains ineligible
for that worker; capable workers can still claim it. A v2 run already assigned to
the affected worker but never acknowledged is retired with a retryable operator
explanation, so it cannot strand that worker's queue; a late acknowledgement is
refused. Acknowledged work is preserved because effects may already have started.

Create or invoke a run with `relayflowVersion: "v2"` and, for repository work,
`repositoryGrant`:

```json
{
  "host": "github",
  "owner": "example",
  "repo": "project",
  "baseBranch": "main",
  "baseSha": "0123456789012345678901234567890123456789",
  "branch": "relayflow/change"
}
```

An active member may launch a repository approved by a workspace owner/admin.
The canonical broker verifies membership, organization, current connection,
numeric repository and pinned base at admission and launch. Optional GitHub
`workflows: true` requires a current owner. Hosted v2 runs cannot supply an
archive or arbitrary resume selector. Repository control environment variables
cannot be supplied to repository-bound runs.
Workspace GitHub/GitLab integration tokens are filtered from these assignments.

The private assignment includes an opaque per-run `sh_fp_` capability, not a
workspace provider token. Workers call
`POST /api/v1/workflows/runs/{runId}/repository/credential` with `{ "phase":
"launch" }` or `refresh`. The first request always performs launch validation,
even if the caller says refresh. GitLab GET/POST/PUT traffic goes to
`/api/v1/workflows/runs/{runId}/gitlab/{proxyPath}` with that capability (bearer,
or Git HTTP Basic password). A first raw GitLab request also performs launch
validation. Terminal runs reject both paths; durable revocation is sent to the
canonical broker through the existing outbox.

## Human wait lifecycle

When the SDK parks at `f.human(question, { to: "slack:@USER_ID" })`, the worker
reports the engine run ID and wait ID. The service atomically parks the hosted
run and records a leased delivery task. Delivery resolves a live Slack user/DM
or `slack:#channel`, then persists the binding before sending one question with
its stable message ID. Slack API failures are stored under
`result.humanWait.deliveryStatus` and `deliveryError`; raw API errors and CLI
recovery commands are not required for a normal answer.

Only verified, workspace-resolved ingress can answer. A DM requires its addressed
human; a channel question accepts a human in its exact question thread. A flat
DM yes/no is accepted only when exactly one outstanding question matches that
human and the answer is later than the question. Supported reactions include
check/cross and thumbs up/down. Bots, edits, wrong teams, changed connections,
ambiguous DMs and revoked run actors cannot answer.

Answers arriving before a post is confirmed remain in the durable ingress queue
for retry after reconciliation. Thread binding is matched before limiting
candidates, and reaction accounts require canonical non-bot user proof.

The answer transaction locks the run and wait, accepts one answer, and queues
one continuation pinned to the original worker, journal and engine ID. Duplicate
events are harmless. The worker records the answer through `flows answer` and
executes `flows resume` internally; the customer replies in Slack. Cancellation
prevents further delivery and continuation. A generic v2 `/resume` is refused:
the authenticated answer is required. `/retry` starts a fresh run and readmits
its repository authority.

Known pre-post permanent failures can be retried with authenticated
`POST /api/v1/workflows/runs/{runId}/human/retry-delivery` after fixing the
connection/recipient; it returns 202. An uncertain post remains lookup-only and
cannot be reset through that endpoint, preventing duplicate questions. The
Slack app needs DM scopes and Events API `message.im` delivery; details live in
relay-control's provider broker documentation.

The journal remains on the original worker's persistent private state volume.
There is no cross-host journal migration. Losing that volume or an uncertain
in-flight execution fails closed for operator recovery, rather than replaying
effects on another host. Do not delete parked journal state during ordinary
terminal-run cleanup.

Slack event subscriptions must include the message events for each supported conversation type (`message.im`, `message.channels`, `message.groups`) and `reaction_added` for reaction answers. Install the corresponding `im:history`, `channels:history`, `groups:history`, `reactions:read` and read/lookup scopes; the app must be able to see the approval channel. A valid connection alone does not prove channel visibility.

A Slack event is consumed by at most one approval. Standalone approval tokens are yes, y, approve, approved, lgtm, ✅ or 👍; rejection tokens are no, n, reject, rejected, decline, declined, ❌ or 👎. Mentions and final punctuation are allowed; qualified prose is rejected. The documented approval/rejection reactions are also accepted. Cancellation prevents recording a delivery or accepting an answer; an already in-flight provider send may still appear, but cannot resume a cancelled run.
