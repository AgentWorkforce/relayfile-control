import { randomUUID } from "node:crypto";
import { z } from "zod";
import type { Database, SqlExecutor } from "./database.ts";
import type { EncryptionKeyring } from "./crypto.ts";
import {
  encryptSecret,
  hashSecret,
  opaqueToken,
  secureEqual,
} from "./crypto.ts";
import {
  BrokerError,
  FlowProviderUnavailable,
  type FlowProviderClient,
} from "./broker.ts";

const uuid = z.uuid();
const coordinates = z
  .string()
  .max(240)
  .refine((v) =>
    v.split(/[./]/).every((part) => /^[A-Za-z0-9_-]+$/.test(part)),
  );
const reference = z
  .string()
  .max(200)
  .regex(/^[A-Za-z0-9][A-Za-z0-9_./-]*$/)
  .refine(
    (v) =>
      !v.includes("..") &&
      !v.includes("//") &&
      !v.endsWith("/") &&
      !v.endsWith(".lock"),
  );
export const repositoryRequest = z
  .strictObject({
    host: z.enum(["github", "gitlab"]).default("github"),
    owner: coordinates,
    repo: z
      .string()
      .min(1)
      .max(240)
      .regex(/^[A-Za-z0-9_.-]+$/)
      .refine((v) => v !== "." && v !== ".."),
    baseBranch: reference,
    baseSha: z.string().regex(/^[a-f0-9]{40}$/),
    branch: reference.refine((v) => v.startsWith("relayflow/")),
    workflows: z.boolean().optional(),
  })
  .refine((v) => v.branch !== v.baseBranch);
const identity = z.object({
  workspaceId: uuid,
  organizationId: uuid,
  userId: uuid,
  runId: uuid,
});
const grant = identity.extend({
  repository: repositoryRequest,
  repositoryId: z.number().int().positive().safe(),
  connectionId: uuid,
  authorizationRevision: z.string().regex(/^\d+$/),
});
export type RepositoryAuthority = z.infer<typeof grant>;
const object = (v: unknown): Record<string, unknown> =>
  v && typeof v === "object" && !Array.isArray(v)
    ? (v as Record<string, unknown>)
    : {};
type Run = Record<string, unknown> & {
  id: string;
  workspace_id: string;
  organization_id: string;
  created_by: string;
  status: string;
  runtime_state: unknown;
  repository_authority: unknown;
};
type Wait = Record<string, unknown> & {
  run_id: string;
  wait_id: string;
  workspace_id: string;
  worker_id: string;
  engine_run_id: string;
  question: string;
  recipient: string;
  message_id: string;
  status: string;
  delivery: unknown;
  claim: string;
};

export class FlowIntegrationError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
  ) {
    super(code);
  }
}
const fail = (code: string, status = 409): never => {
  throw new FlowIntegrationError(status, code);
};
const binding = z.object({
  connectionId: uuid,
  authorizationRevision: z.string().regex(/^\d+$/),
  teamId: z.string().regex(/^T[A-Z0-9]{6,}$/),
  channel: z.string().regex(/^[CDG][A-Z0-9]{6,}$/),
  userId: z
    .string()
    .regex(/^[UW][A-Z0-9]{6,}$/)
    .optional(),
  dm: z.boolean(),
});
const delivery = binding.extend({
  ts: z.string().regex(/^\d+\.\d+$/),
  threadTs: z
    .string()
    .regex(/^\d+\.\d+$/)
    .optional(),
});
const credentialResponse = z.discriminatedUnion("host", [
  z.strictObject({
    host: z.literal("github"),
    repositoryId: z.number().int().positive().safe(),
    token: z.string().min(1),
    expiresAt: z.string(),
  }),
  z.strictObject({
    host: z.literal("gitlab"),
    repositoryId: z.number().int().positive().safe(),
    proxy: z.literal(true),
  }),
]);

/** Durable Flows domain state. Provider secrets and canonical membership stay across HTTP. */
export class FlowProviderIntegrations {
  private draining = false;
  constructor(
    private readonly db: Database,
    private readonly keys: EncryptionKeyring,
    private readonly broker: FlowProviderClient,
    private readonly queueWaitMs: number,
    private readonly scopedSlackIngress = false,
  ) {}

  private async run(runId: string): Promise<Run> {
    const row = (
      await this.db.query<Run>(
        "SELECT * FROM selfhost_workflow_runs WHERE id=$1",
        [runId],
      )
    ).rows[0];
    if (!row) fail("run_not_found", 404);
    return row!;
  }
  private identity(run: Run) {
    return identity.parse({
      workspaceId: run.workspace_id,
      organizationId: run.organization_id,
      userId: run.created_by,
      runId: run.id,
    });
  }
  async verifyMembership(runId: string) {
    await this.broker("membership", this.identity(await this.run(runId)));
  }

  async admit(
    input: z.infer<typeof identity>,
    requested: unknown,
  ): Promise<RepositoryAuthority> {
    const repository = repositoryRequest.parse(requested);
    const parsed = grant.safeParse(
      await this.broker("repository/admit", { ...input, repository }),
    );
    if (!parsed.success)
      throw new FlowProviderUnavailable("Invalid provider grant response");
    const response = parsed.data;
    if (
      JSON.stringify(identity.parse(response)) !==
        JSON.stringify(identity.parse(input)) ||
      JSON.stringify(response.repository) !== JSON.stringify(repository)
    )
      fail("repository_broker_binding_invalid", 502);
    return response;
  }

  async credential(
    runId: string,
    token: string | null,
    phase: "launch" | "refresh",
  ) {
    const run = await this.proxyRun(runId, token);
    const authority = providerParse(grant, run.repository_authority);
    if (
      authority.runId !== runId ||
      authority.workspaceId !== run.workspace_id ||
      authority.userId !== run.created_by ||
      authority.organizationId !== run.organization_id
    )
      fail("repository_grant_binding_invalid", 502);
    const effectivePhase =
      phase === "refresh" &&
      object(run.runtime_state).repositoryLaunchVerified === true
        ? "refresh"
        : "launch";
    const parsed = credentialResponse.safeParse(
      await this.broker("repository/credential", {
        grant: authority,
        phase: effectivePhase,
      }),
    );
    if (!parsed.success) fail("repository_broker_credential_invalid", 502);
    const value = parsed.data!;
    if (
      value.repositoryId !== authority.repositoryId ||
      value.host !== authority.repository.host
    )
      fail("repository_broker_binding_invalid", 502);
    if (
      value.host === "github" &&
      (typeof value.token !== "string" ||
        !value.token ||
        typeof value.expiresAt !== "string" ||
        !Number.isFinite(Date.parse(value.expiresAt)) ||
        Date.parse(value.expiresAt) <= Date.now() + 60_000)
    )
      fail("repository_broker_credential_invalid", 502);
    const live = await this.db.query(
      "UPDATE selfhost_workflow_runs SET runtime_state=runtime_state || '{\"repositoryLaunchVerified\":true}'::jsonb WHERE id=$1 AND status IN ('pending','running') RETURNING id",
      [runId],
    );
    if (!live.rows.length) fail("flow_run_revoked", 403);
    return value;
  }

  async proxyRun(runId: string, token: string | null): Promise<Run> {
    if (!uuid.safeParse(runId).success || !token?.startsWith("sh_fp_"))
      fail("unauthorized", 401);
    const run = await this.run(runId);
    if (
      typeof run.provider_proxy_hash !== "string" ||
      !secureEqual(hashSecret(token!), run.provider_proxy_hash) ||
      !["pending", "running"].includes(run.status)
    )
      fail("unauthorized", 401);
    return run;
  }

  async gitlab(
    runId: string,
    token: string | null,
    input: {
      method: string;
      path: string;
      body?: string;
      contentType?: string;
    },
  ) {
    const run = await this.proxyRun(runId, token);
    const authority = providerParse(grant, run.repository_authority);
    if (
      authority.runId !== runId ||
      authority.workspaceId !== run.workspace_id ||
      authority.userId !== run.created_by ||
      authority.organizationId !== run.organization_id ||
      authority.repository.host !== "gitlab"
    )
      fail("repository_grant_binding_invalid", 502);
    if (object(run.runtime_state).repositoryLaunchVerified !== true)
      await this.credential(runId, token, "launch");
    return await this.broker("repository/gitlab", {
      grant: authority,
      ...input,
    });
  }

  /** Called in the worker terminal-report transaction, only after the run's terminal CAS wins. */
  async recordWait(
    tx: SqlExecutor,
    runId: string,
    workerId: string,
    result: Record<string, unknown>,
  ) {
    if (result.completionReason !== "needs_human") return;
    const parsed = z
      .object({
        engineRunId: z.string().regex(/^[A-Za-z0-9_-]{1,128}$/),
        humanWait: z.object({
          waitId: z.string().regex(/^human-[1-9]\d*$/),
          question: z.string().min(1).max(8000),
          to: z.string().min(1).max(200),
        }),
      })
      .parse(result);
    const run = (
      await tx.query<Run>(
        "SELECT * FROM selfhost_workflow_runs WHERE id=$1 FOR UPDATE",
        [runId],
      )
    ).rows[0];
    if (!run) throw new FlowIntegrationError(404, "run_not_found");
    if (object(run.runtime_state).version !== 1)
      fail("human_wait_runtime_unsupported");
    const state = object(run.runtime_state);
    if (state.engineRunId && state.engineRunId !== parsed.engineRunId)
      fail("human_wait_journal_changed");
    this.identity(run);
    await tx.query(
      `INSERT INTO selfhost_flow_human_waits(run_id,wait_id,workspace_id,worker_id,engine_run_id,question,recipient,message_id)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(run_id,wait_id) DO NOTHING`,
      [
        runId,
        parsed.humanWait.waitId,
        run.workspace_id,
        workerId,
        parsed.engineRunId,
        parsed.humanWait.question,
        parsed.humanWait.to,
        randomUUID(),
      ],
    );
    await tx.query(
      "UPDATE selfhost_workflow_runs SET runtime_state=runtime_state || $2::jsonb WHERE id=$1",
      [runId, JSON.stringify({ engineRunId: parsed.engineRunId })],
    );
  }

  /** A leased outbox: ambiguous Slack posts are reconciled, never blindly posted again. */
  async drain(): Promise<void> {
    if (this.draining) return;
    this.draining = true;
    try {
      const candidates = await this.db
        .query<Wait>(`SELECT * FROM selfhost_flow_human_waits
        WHERE status IN ('pending','resolving','posting','ambiguous') AND (claim_until IS NULL OR claim_until<now())
        ORDER BY created_at LIMIT 10`);
      for (const wait of candidates.rows) {
        const claim = randomUUID();
        const claimed = await this.db.query<Wait>(
          `UPDATE selfhost_flow_human_waits SET claim=$3,claim_until=now()+interval '60 seconds',
          status=CASE WHEN status='pending' THEN 'resolving' ELSE status END WHERE run_id=$1 AND wait_id=$2
          AND status IN ('pending','resolving','posting','ambiguous') AND (claim_until IS NULL OR claim_until<now()) RETURNING *`,
          [wait.run_id, wait.wait_id, claim],
        );
        if (!claimed.rows[0]) continue;
        await this.deliver(claimed.rows[0]).catch(async (error) => {
          const code =
            error instanceof BrokerError ||
            error instanceof FlowIntegrationError
              ? error.code
              : "approval_delivery_unavailable";
          // Before posting, a permanent refusal is actionable. Once a post may
          // have reached Slack, only reconciliation is safe, even after a 4xx.
          const permanent =
            (error instanceof BrokerError ||
              error instanceof FlowIntegrationError) &&
            error.status < 500;
          await this.db.transaction(async (tx) => {
            await tx.query(
              "SELECT id FROM selfhost_workflow_runs WHERE id=$1 FOR UPDATE",
              [wait.run_id],
            );
            const updated = await tx.query<Wait>(
              `UPDATE selfhost_flow_human_waits SET status=CASE WHEN status='posting' THEN 'ambiguous' WHEN status='resolving' AND $5 THEN 'failed' ELSE status END,
              last_error=$4,claim_until=now()+interval '30 seconds' WHERE run_id=$1 AND wait_id=$2 AND claim=$3 RETURNING *`,
              [wait.run_id, wait.wait_id, claim, code, permanent],
            );
            if (updated.rows[0])
              await this.projectDelivery(tx, updated.rows[0]);
          });
        });
      }
    } finally {
      this.draining = false;
    }
  }

  private async deliver(wait: Wait) {
    const run = await this.run(wait.run_id);
    if (
      run.status !== "failed" ||
      object(run.result).completionReason !== "needs_human"
    ) {
      await this.db.query(
        "UPDATE selfhost_flow_human_waits SET status='cancelled' WHERE run_id=$1 AND wait_id=$2 AND claim=$3",
        [wait.run_id, wait.wait_id, wait.claim],
      );
      return;
    }
    const actor = this.identity(run);
    let target: z.infer<typeof binding>;
    if (!wait.delivery) {
      // Scoped intake drops DMs and reactions. Never invite an answer we
      // cannot consume. Existing ambiguous posts remain lookup-only.
      if (this.scopedSlackIngress) fail("slack_approval_ingress_restricted");
      const user = /^(?:slack:)?@?([A-Za-z0-9][A-Za-z0-9._-]{0,99})$/.exec(
        wait.recipient,
      );
      const channel = /^slack:#([A-Za-z0-9][A-Za-z0-9._-]{0,99})$/.exec(
        wait.recipient,
      );
      if (!user && !channel) fail("human_recipient_unsupported");
      target = providerParse(
        binding,
        await this.broker("slack", {
          ...actor,
          action: "resolve",
          ...(user ? { user: user[1] } : { channelName: channel![1] }),
        }),
      );
      const persisted = await this.db.query(
        `UPDATE selfhost_flow_human_waits SET delivery=$4::jsonb,status='posting',updated_at=now()
        WHERE run_id=$1 AND wait_id=$2 AND claim=$3 AND status='resolving' RETURNING run_id`,
        [wait.run_id, wait.wait_id, wait.claim, JSON.stringify(target)],
      );
      if (!persisted.rows.length) return;
    } else {
      target = providerParse(binding, wait.delivery);
      const { userId: _recipient, ...providerBinding } = target;
      const found = await this.broker("slack", {
        ...actor,
        ...providerBinding,
        action: "lookup",
        messageId: wait.message_id,
      });
      if (!found) fail("approval_delivery_unconfirmed");
      await this.recordDelivery(
        wait,
        providerParse(delivery, { ...target, ...object(found) }),
      );
      return;
    }
    const text = `${target.userId ? `<@${target.userId}> ` : ""}A flow needs your decision:\n> ${escapeSlack(wait.question).replace(/\n/g, "\n> ")}\nReply yes or no here (or react ✅ / ❌).`;
    const { userId: _recipient, ...providerBinding } = target;
    const active = await this.db.query(
      `SELECT w.run_id FROM selfhost_flow_human_waits w JOIN selfhost_workflow_runs r ON r.id=w.run_id
      WHERE w.run_id=$1 AND w.wait_id=$2 AND w.claim=$3 AND w.status='posting' AND r.status='failed' AND r.result->>'completionReason'='needs_human'`,
      [wait.run_id, wait.wait_id, wait.claim],
    );
    if (!active.rows.length) return;
    const posted = await this.broker("slack", {
      ...actor,
      ...providerBinding,
      action: "post",
      messageId: wait.message_id,
      text,
    });
    await this.recordDelivery(
      wait,
      providerParse(delivery, { ...target, ...object(posted) }),
    );
  }

  private async recordDelivery(wait: Wait, target: z.infer<typeof delivery>) {
    await this.db.transaction(async (tx) => {
      await tx.query(
        "SELECT id FROM selfhost_workflow_runs WHERE id=$1 FOR UPDATE",
        [wait.run_id],
      );
      const updated = await tx.query<Wait>(
        `UPDATE selfhost_flow_human_waits SET delivery=$4::jsonb,status='delivered',last_error=NULL,claim=NULL,claim_until=NULL,updated_at=now()
        WHERE run_id=$1 AND wait_id=$2 AND claim=$3 AND status IN ('posting','ambiguous') RETURNING *`,
        [wait.run_id, wait.wait_id, wait.claim, JSON.stringify(target)],
      );
      if (updated.rows[0]) await this.projectDelivery(tx, updated.rows[0]);
    });
  }

  private async projectDelivery(tx: SqlExecutor, wait: Wait) {
    const summary =
      wait.status === "delivered"
        ? "Waiting for your answer in Slack. Reply yes or no to the approval question."
        : wait.status === "failed"
          ? wait.last_error === "slack_approval_ingress_restricted"
            ? "Slack approval delivery is disabled on this deployment. Restore an approval-capable route before retrying."
            : "The approval question could not be delivered to Slack. Fix the recipient or connection, then retry delivery."
          : wait.status === "ambiguous"
            ? "Slack approval delivery is unconfirmed. Checking for the original question."
            : "Preparing the Slack approval question.";
    await tx.query(
      `UPDATE selfhost_workflow_runs SET result=jsonb_set(result,'{humanWait}',COALESCE(result->'humanWait','{}'::jsonb) || $2::jsonb),summary=$3,updated_at=now()
      WHERE id=$1 AND status='failed' AND result->>'completionReason'='needs_human'`,
      [
        wait.run_id,
        JSON.stringify({
          deliveryStatus: wait.status,
          ...(wait.last_error
            ? { deliveryError: wait.last_error }
            : { deliveryError: null }),
        }),
        summary,
      ],
    );
  }

  /** Only a known pre-post failure may be retried; ambiguous sends remain lookup-only. */
  async retryDelivery(workspaceId: string, runId: string) {
    return this.db.transaction(async (tx) => {
      const run = (
        await tx.query<Run>(
          "SELECT * FROM selfhost_workflow_runs WHERE workspace_id=$1 AND id=$2 FOR UPDATE",
          [workspaceId, runId],
        )
      ).rows[0];
      if (
        !run ||
        run.status !== "failed" ||
        object(run.result).completionReason !== "needs_human"
      )
        fail("human_delivery_retry_unavailable", 409);
      if (this.scopedSlackIngress) fail("slack_approval_ingress_restricted");
      const updated = await tx.query<Wait>(
        `UPDATE selfhost_flow_human_waits SET status='pending',claim=NULL,claim_until=NULL,last_error=NULL,updated_at=now()
        WHERE run_id=$1 AND status='failed' AND delivery IS NULL RETURNING *`,
        [runId],
      );
      if (!updated.rows[0]) fail("human_delivery_retry_unavailable", 409);
      await this.projectDelivery(tx, updated.rows[0]!);
      return { queued: true };
    });
  }

  /** Input comes only from verified, workspace-resolved provider ingress. */
  async ingestSlack(input: {
    workspaceId: string;
    connectionId?: string | null;
    eventId?: string;
    payload: unknown;
  }): Promise<boolean> {
    try {
      return await this.ingestVerifiedSlack(input);
    } catch (error) {
      // A stale connection, wrong team or removed actor refuses this answer;
      // it must not poison ordinary Slack envelope projection. Outages still
      // retry the envelope so a valid answer is not lost.
      if (
        (error instanceof BrokerError ||
          error instanceof FlowIntegrationError) &&
        error.status < 500
      )
        return false;
      throw error;
    }
  }

  private async ingestVerifiedSlack(input: {
    workspaceId: string;
    connectionId?: string | null;
    eventId?: string;
    payload: unknown;
  }): Promise<boolean> {
    const outer = object(input.payload);
    const payload = Object.keys(object(outer.payload)).length
      ? object(outer.payload)
      : outer;
    const event = Object.keys(object(payload.event)).length
      ? object(payload.event)
      : payload;
    const teamId = payload.team_id ?? event.team ?? object(payload.team).id;
    const reaction = event.type === "reaction_added";
    const channel = reaction ? object(event.item).channel : event.channel;
    const ts = reaction ? object(event.item).ts : event.ts;
    const userId = event.user;
    if (
      typeof teamId !== "string" ||
      typeof channel !== "string" ||
      typeof ts !== "string" ||
      typeof userId !== "string" ||
      !/^[UW][A-Z0-9]{6,}$/.test(userId) ||
      !/^\d+\.\d+$/.test(ts) ||
      event.bot_id ||
      event.is_bot === true ||
      (event.subtype && event.subtype !== "thread_broadcast") ||
      (reaction && object(event.item).type !== "message")
    )
      return false;
    const answer = reaction
      ? parseReaction(String(event.reaction ?? ""))
      : parseAnswer(String(event.text ?? ""));
    if (answer === undefined) return false;
    if (
      !(
        await this.db.query(
          `SELECT run_id FROM selfhost_flow_human_waits WHERE status IN ('delivered','posting','ambiguous')
      AND delivery->>'channel'=$1 AND delivery->>'teamId'=$2 LIMIT 1`,
          [channel, teamId],
        )
      ).rows.length
    )
      return false;
    const mapping = object(
      await this.broker("slack/workspace", {
        workspaceId: input.workspaceId,
        ...(input.connectionId ? { connectionId: input.connectionId } : {}),
        teamId,
      }),
    );
    if (
      typeof mapping.workspaceId !== "string" ||
      (uuid.safeParse(input.workspaceId).success &&
        mapping.workspaceId !== input.workspaceId) ||
      (input.connectionId && mapping.connectionId !== input.connectionId)
    )
      fail("slack_workspace_binding_invalid", 502);
    const threadTs = reaction
      ? ts
      : typeof event.thread_ts === "string"
        ? event.thread_ts
        : undefined;
    const candidates = await this.db.query<Wait>(
      `SELECT * FROM selfhost_flow_human_waits WHERE workspace_id=$1 AND status='delivered'
      AND delivery->>'channel'=$2 AND delivery->>'teamId'=$3 AND delivery->>'connectionId'=$4 AND delivery->>'authorizationRevision'=$5
      AND (delivery->>'userId' IS NULL OR delivery->>'userId'=$6)
      AND (($7::text IS NOT NULL AND (CASE WHEN $9::boolean THEN delivery->>'ts' ELSE COALESCE(delivery->>'threadTs',delivery->>'ts') END)=$7)
        OR ($7::text IS NULL AND delivery->>'dm'='true' AND (delivery->>'ts')::numeric<$8::numeric))
      ORDER BY created_at DESC LIMIT 2`,
      [
        mapping.workspaceId,
        channel,
        teamId,
        mapping.connectionId,
        mapping.authorizationRevision,
        userId,
        threadTs ?? null,
        ts,
        reaction,
      ],
    );
    const matches = candidates.rows.filter((wait) => {
      const posted = providerParse(delivery, wait.delivery);
      return (
        (!posted.userId || posted.userId === userId) &&
        (threadTs
          ? threadTs === (reaction ? posted.ts : (posted.threadTs ?? posted.ts))
          : posted.dm && Number(ts) > Number(posted.ts))
      );
    });
    // A provider may have posted before its response/receipt was persisted.
    // Keep a potentially matching answer in the durable ingress queue until
    // reconciliation gives it the authoritative question timestamp.
    if (matches.length !== 1 || !threadTs) {
      const pending = await this.db.query(
        `SELECT run_id FROM selfhost_flow_human_waits WHERE workspace_id=$1 AND status IN ('posting','ambiguous')
        AND delivery->>'channel'=$2 AND delivery->>'teamId'=$3 AND delivery->>'connectionId'=$4 AND delivery->>'authorizationRevision'=$5
        AND (delivery->>'userId' IS NULL OR delivery->>'userId'=$6) AND ($7::text IS NOT NULL OR delivery->>'dm'='true') LIMIT 1`,
        [
          mapping.workspaceId,
          channel,
          teamId,
          mapping.connectionId,
          mapping.authorizationRevision,
          userId,
          threadTs ?? null,
        ],
      );
      if (pending.rows.length)
        throw new FlowProviderUnavailable("approval_delivery_pending");
    }
    if (matches.length !== 1) return false;
    const wait = matches[0]!;
    const run = await this.run(wait.run_id);
    await this.broker("membership", this.identity(run));
    const human = object(
      await this.broker("slack", {
        ...this.identity(run),
        action: "human",
        user: userId,
        connectionId: mapping.connectionId,
        authorizationRevision: mapping.authorizationRevision,
        teamId,
      }),
    );
    if (
      human.human !== true ||
      human.userId !== userId ||
      human.teamId !== teamId ||
      human.connectionId !== mapping.connectionId ||
      human.authorizationRevision !== mapping.authorizationRevision
    )
      throw new FlowProviderUnavailable("slack_human_proof_invalid");
    return this.answer(wait, {
      waitId: wait.wait_id,
      answer,
      answeredBy: `slack:${userId}`,
      sourceTs: ts,
      // Native Slack event_id is stable across ingress retries and forwarding
      // surfaces. Fallback covers direct fixtures/native events lacking it.
      sourceEventId:
        typeof payload.event_id === "string"
          ? payload.event_id
          : (input.eventId ??
            [
              teamId,
              channel,
              event.type ?? "message",
              event.event_ts ?? ts,
              userId,
              event.reaction ?? "",
            ].join(":")),
    });
  }

  private async answer(
    wait: Wait,
    value: Record<string, unknown>,
  ): Promise<boolean> {
    const { sourceEventId, ...answer } = value;
    return this.db.transaction(async (tx) => {
      await tx.query("SELECT id FROM selfhost_workers WHERE id=$1 FOR SHARE", [
        wait.worker_id,
      ]);
      const run = (
        await tx.query<Run>(
          "SELECT * FROM selfhost_workflow_runs WHERE id=$1 FOR UPDATE",
          [wait.run_id],
        )
      ).rows[0];
      const locked = (
        await tx.query<Wait>(
          "SELECT * FROM selfhost_flow_human_waits WHERE run_id=$1 AND wait_id=$2 FOR UPDATE",
          [wait.run_id, wait.wait_id],
        )
      ).rows[0];
      if (!locked || locked.status !== "delivered") return false;
      if (
        !run ||
        run.status !== "failed" ||
        object(run.result).completionReason !== "needs_human"
      )
        return false;
      const consumed = await tx.query(
        `INSERT INTO selfhost_flow_approval_events(workspace_id,event_id,run_id,wait_id) VALUES($1,$2,$3,$4)
        ON CONFLICT(workspace_id,event_id) DO NOTHING RETURNING event_id`,
        [run.workspace_id, sourceEventId, wait.run_id, wait.wait_id],
      );
      if (!consumed.rows.length) return false;
      const worker = (
        await tx.query(
          "SELECT id FROM selfhost_workers WHERE id=$1 AND workspace_id=$2 AND revoked_at IS NULL",
          [wait.worker_id, run.workspace_id],
        )
      ).rows[0];
      if (!worker) {
        await tx.query(
          "UPDATE selfhost_flow_human_waits SET status='answered',answer=$3::jsonb,last_error='human_resume_worker_unavailable',updated_at=now() WHERE run_id=$1 AND wait_id=$2",
          [run.id, wait.wait_id, JSON.stringify(answer)],
        );
        await tx.query(
          "UPDATE selfhost_workflow_runs SET result=result || $2::jsonb,summary='Your Slack answer was recorded, but the original worker is unavailable. An operator must restore its journal before continuation.',updated_at=now() WHERE id=$1",
          [
            run.id,
            JSON.stringify({
              humanAnswer: {
                ...answer,
                resume: {
                  status: "blocked",
                  reason: "human_resume_worker_unavailable",
                },
              },
            }),
          ],
        );
        await tx.query(
          "INSERT INTO selfhost_run_events(id,run_id,sequence,event_type,payload) SELECT $1,$2,COALESCE(MAX(sequence),0)+1,'human.answered',$3::jsonb FROM selfhost_run_events WHERE run_id=$2",
          [
            randomUUID(),
            run.id,
            JSON.stringify({
              waitId: wait.wait_id,
              resumeStatus: "blocked",
              reason: "human_resume_worker_unavailable",
            }),
          ],
        );
        return true;
      }
      const nextId = randomUUID();
      const proxyToken = opaqueToken("sh_fp_");
      const state = {
        ...object(run.runtime_state),
        engineRunId: wait.engine_run_id,
        answer,
      };
      await tx.query(
        `INSERT INTO selfhost_workflow_runs(id,workspace_id,organization_id,flow_id,workflow_name,workflow,file_type,workflow_file_name,
        dispatch_type,status,trigger,inputs,env_secrets_ciphertext,requested_worker_id,requested_tags,resumed_from_run_id,created_by,created_by_email,
        repository_authority,runtime_state,provider_proxy_hash,provider_proxy_ciphertext)
        SELECT $2::uuid,workspace_id,organization_id,flow_id,workflow_name,workflow,file_type,workflow_file_name,'worker','pending','human_answer',inputs,
        env_secrets_ciphertext,$3,requested_tags,id,created_by,created_by_email,
        CASE WHEN repository_authority IS NULL THEN NULL ELSE jsonb_set(repository_authority,'{runId}',to_jsonb($2::uuid::text)) END,
        $4::jsonb,$5,$6 FROM selfhost_workflow_runs WHERE id=$1`,
        [
          run.id,
          nextId,
          wait.worker_id,
          JSON.stringify(state),
          hashSecret(proxyToken),
          encryptSecret(proxyToken, this.keys.active),
        ],
      );
      await tx.query(
        `INSERT INTO selfhost_work_assignments(id,workspace_id,worker_id,run_id,status,queue_deadline)
        VALUES($1,$2,$3,$4,'queued',$5)`,
        [
          randomUUID(),
          run.workspace_id,
          wait.worker_id,
          nextId,
          new Date(Date.now() + this.queueWaitMs),
        ],
      );
      await tx.query(
        "UPDATE selfhost_flow_human_waits SET status='answered',answer=$3::jsonb,resume_run_id=$4,updated_at=now() WHERE run_id=$1 AND wait_id=$2",
        [run.id, wait.wait_id, JSON.stringify(answer), nextId],
      );
      await tx.query(
        "UPDATE selfhost_workflow_runs SET result=result || $2::jsonb,summary='Your Slack answer was recorded. The flow is queued to continue.',updated_at=now() WHERE id=$1",
        [
          run.id,
          JSON.stringify({
            humanAnswer: {
              ...answer,
              resume: { runId: nextId, status: "queued" },
            },
          }),
        ],
      );
      await tx.query(
        "INSERT INTO selfhost_run_events(id,run_id,sequence,event_type,payload) SELECT $1,$2,COALESCE(MAX(sequence),0)+1,'human.answered',$3::jsonb FROM selfhost_run_events WHERE run_id=$2",
        [
          randomUUID(),
          run.id,
          JSON.stringify({ waitId: wait.wait_id, resumeRunId: nextId }),
        ],
      );
      return true;
    });
  }

  async cancel(workspaceId: string, runId: string): Promise<boolean> {
    if (!uuid.safeParse(runId).success) fail("invalid_run_id", 400);
    return this.db.transaction(async (tx) => {
      await tx.query(
        "SELECT id FROM selfhost_workflow_runs WHERE workspace_id=$1 AND id=$2 FOR UPDATE",
        [workspaceId, runId],
      );
      const changed = await tx.query(
        `UPDATE selfhost_flow_human_waits SET status='cancelled',updated_at=now() WHERE workspace_id=$1 AND run_id=$2 AND status NOT IN ('answered','cancelled') RETURNING run_id`,
        [workspaceId, runId],
      );
      if (changed.rows.length)
        await tx.query(
          "UPDATE selfhost_workflow_runs SET status='cancelled',updated_at=now() WHERE id=$1 AND status='failed' AND result->>'completionReason'='needs_human'",
          [runId],
        );
      return changed.rows.length > 0;
    });
  }
}

const escapeSlack = (value: string) =>
  value.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
export function parseAnswer(text: string): boolean | undefined {
  const clean = text
    .replace(/<@[A-Z0-9]+(?:\|[^>]*)?>/g, " ")
    .trim()
    .toLowerCase();
  if (
    /^(yes|y|approve|approved|lgtm)[.!]*$/.test(clean) ||
    ["✅", "👍"].includes(clean)
  )
    return true;
  if (
    /^(no|n|reject|rejected|decline|declined)[.!]*$/.test(clean) ||
    ["❌", "👎"].includes(clean)
  )
    return false;
  return undefined;
}
function parseReaction(value: string): boolean | undefined {
  if (
    ["white_check_mark", "heavy_check_mark", "+1", "thumbsup"].includes(value)
  )
    return true;
  if (["x", "-1", "thumbsdown"].includes(value)) return false;
  return undefined;
}

function providerParse<T>(schema: z.ZodType<T>, value: unknown): T {
  const parsed = schema.safeParse(value);
  if (!parsed.success)
    throw new FlowProviderUnavailable("provider_response_invalid");
  return parsed.data;
}
