ALTER TABLE selfhost_workflow_runs ADD COLUMN organization_id uuid;
ALTER TABLE selfhost_workflow_runs ADD COLUMN repository_authority jsonb;
ALTER TABLE selfhost_workflow_runs ADD COLUMN runtime_state jsonb;
ALTER TABLE selfhost_workflow_runs ADD COLUMN provider_proxy_hash text;
ALTER TABLE selfhost_workflow_runs ADD COLUMN provider_proxy_ciphertext text;

CREATE TABLE selfhost_flow_human_waits (
  run_id uuid NOT NULL REFERENCES selfhost_workflow_runs(id) ON DELETE CASCADE,
  wait_id text NOT NULL,
  workspace_id uuid NOT NULL,
  worker_id uuid NOT NULL REFERENCES selfhost_workers(id),
  engine_run_id text NOT NULL,
  question text NOT NULL,
  recipient text NOT NULL,
  message_id uuid NOT NULL UNIQUE,
  status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','resolving','posting','ambiguous','delivered','answered','failed','cancelled')),
  delivery jsonb,
  claim uuid,
  claim_until timestamptz,
  last_error text,
  answer jsonb,
  resume_run_id uuid REFERENCES selfhost_workflow_runs(id),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(run_id,wait_id)
);
CREATE INDEX selfhost_flow_human_wait_delivery_idx ON selfhost_flow_human_waits(workspace_id,status);

CREATE INDEX selfhost_flow_human_wait_drain_idx ON selfhost_flow_human_waits(created_at,claim_until)
  WHERE status IN ('pending','resolving','posting','ambiguous');
CREATE TABLE selfhost_flow_approval_events (
  workspace_id uuid NOT NULL,
  event_id text NOT NULL,
  run_id uuid NOT NULL REFERENCES selfhost_workflow_runs(id) ON DELETE CASCADE,
  wait_id text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(workspace_id,event_id),
  CONSTRAINT selfhost_flow_approval_events_wait_fk FOREIGN KEY(run_id,wait_id)
    REFERENCES selfhost_flow_human_waits(run_id,wait_id) ON DELETE CASCADE
);
CREATE INDEX selfhost_flow_approval_event_wait_idx ON selfhost_flow_approval_events(run_id,wait_id);
