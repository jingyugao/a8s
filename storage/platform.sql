-- Persistence for the Pi Platform, including the opt-in durable Thread mode.
-- No runtime applies this DDL. Provision the schema explicitly.
-- Implement SaveAgent + follower updates in one transaction. Serialize Workspace
-- insert/selection with publication by locking the parent Agent row first.
-- CAS each affected Workspace by revision; write its child records and cursor in
-- the same transaction. Version and event rows are insert-only for the app role.
CREATE TABLE a8s_pi_agents (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    id text NOT NULL,
    name text NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    desired_version_id text NOT NULL,
    PRIMARY KEY (tenant_id, project_id, id),
    UNIQUE (tenant_id, project_id, name)
);

CREATE TABLE a8s_pi_agent_versions (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    agent_id text NOT NULL,
    id text NOT NULL,
    package_ref text NOT NULL,
    package_digest text NOT NULL CHECK (package_digest ~ '^sha256:[0-9a-f]{64}$'),
    manifest_digest text NOT NULL CHECK (manifest_digest ~ '^sha256:[0-9a-f]{64}$'),
    sandbox jsonb NOT NULL CHECK (sandbox->>'serviceKind' IS NOT DISTINCT FROM 'pod'),
    model_policy_ref text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, project_id, agent_id, id),
    FOREIGN KEY (tenant_id, project_id, agent_id) REFERENCES a8s_pi_agents
);
ALTER TABLE a8s_pi_agents ADD CONSTRAINT a8s_pi_agent_desired_version
    FOREIGN KEY (tenant_id, project_id, id, desired_version_id)
    REFERENCES a8s_pi_agent_versions DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE a8s_pi_agent_requests (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    agent_id text NOT NULL,
    kind text NOT NULL,
    request_key text NOT NULL,
    fingerprint text NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    version_id text NOT NULL,
    PRIMARY KEY (tenant_id, project_id, agent_id, kind, request_key),
    FOREIGN KEY (tenant_id, project_id, agent_id, version_id) REFERENCES a8s_pi_agent_versions
);

CREATE TABLE a8s_pi_workspaces (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    id text NOT NULL,
    agent_id text NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    service_kind text NOT NULL CHECK (service_kind = 'pod'),
    version_policy text NOT NULL CHECK (version_policy IN ('followLatest','fixed')),
    desired_version_id text NOT NULL,
    available_version_id text,
    box_version_id text NOT NULL,
    desired_state text NOT NULL CHECK (desired_state IN ('online','offline')),
    status text NOT NULL CHECK (status IN ('creating','ready','draining','drained','blocked')),
    version_uncertain boolean NOT NULL DEFAULT false,
    box_power text NOT NULL DEFAULT '' CHECK (box_power IN ('','suspended','unknown')),
    operation_id text,
    harness_after bigint NOT NULL DEFAULT 0 CHECK (harness_after >= 0),
    durable boolean NOT NULL DEFAULT false,
    last_event_id bigint NOT NULL DEFAULT 0 CHECK (last_event_id >= 0),
    occupied_run_id text,
    execution_epoch bigint NOT NULL DEFAULT 0 CHECK (execution_epoch >= 0),
    PRIMARY KEY (tenant_id, project_id, id),
    FOREIGN KEY (tenant_id, project_id, agent_id, desired_version_id) REFERENCES a8s_pi_agent_versions,
    FOREIGN KEY (tenant_id, project_id, agent_id, available_version_id) REFERENCES a8s_pi_agent_versions,
    FOREIGN KEY (tenant_id, project_id, agent_id, box_version_id) REFERENCES a8s_pi_agent_versions
);
CREATE INDEX a8s_pi_workspaces_agent ON a8s_pi_workspaces (tenant_id, project_id, agent_id, id);

-- Fixed-Harness Workspaces own two bindings; durable Workspaces own a Box.
-- The endpoint index spans both kinds. Persist canonical origins, never tokens.
CREATE TABLE a8s_pi_bindings (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    workspace_id text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('harness','box')),
    id text NOT NULL,
    endpoint text NOT NULL UNIQUE,
    epoch bigint NOT NULL CHECK (epoch > 0),
    PRIMARY KEY (tenant_id, project_id, workspace_id, kind),
    UNIQUE (kind, id),
    FOREIGN KEY (tenant_id, project_id, workspace_id) REFERENCES a8s_pi_workspaces
);

CREATE TABLE a8s_pi_operations (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    workspace_id text NOT NULL,
    id text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('prepare','sync','drain','suspend_box','resume_box')),
    status text NOT NULL CHECK (status IN ('running','succeeded','failed','outcome_unknown')),
    version_id text,
    started_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, project_id, workspace_id, id),
    FOREIGN KEY (tenant_id, project_id, workspace_id) REFERENCES a8s_pi_workspaces
);
ALTER TABLE a8s_pi_workspaces ADD CONSTRAINT a8s_pi_current_operation
    FOREIGN KEY (tenant_id, project_id, id, operation_id)
    REFERENCES a8s_pi_operations DEFERRABLE INITIALLY DEFERRED;
CREATE UNIQUE INDEX a8s_pi_active_operation ON a8s_pi_operations (tenant_id, project_id, workspace_id) WHERE status = 'running';

CREATE TABLE a8s_pi_sessions (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    workspace_id text NOT NULL,
    id text NOT NULL,
    agent_version_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('creating','ready','failed','outcome_unknown')),
    created_at timestamptz NOT NULL,
    context_generation bigint NOT NULL DEFAULT 0 CHECK (context_generation >= 0),
    context_revision bigint NOT NULL DEFAULT 0 CHECK (context_revision >= 0),
    context_leaf_id text,
    last_stream_seq bigint NOT NULL DEFAULT 0 CHECK (last_stream_seq >= 0),
    CONSTRAINT a8s_pi_session_context CHECK (
        (context_revision = 0 AND context_generation = 0 AND context_leaf_id IS NULL)
        OR (context_revision > 0 AND context_generation > 0)
    ),
    PRIMARY KEY (tenant_id, project_id, workspace_id, id),
    UNIQUE (tenant_id, project_id, id),
    FOREIGN KEY (tenant_id, project_id, workspace_id) REFERENCES a8s_pi_workspaces
);

-- In this slice bindings never change. Retain them even on drain or loss.
CREATE TABLE a8s_pi_runs (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    workspace_id text NOT NULL,
    id text NOT NULL,
    session_id text NOT NULL,
    actor_id text,
    request_key text NOT NULL,
    agent_version_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('accepted','running','completed','failed','cancelled','interrupted','outcome_unknown')),
    unresolved boolean NOT NULL,
    cancel_pending boolean NOT NULL,
    locally_finished boolean NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    started_at timestamptz,
    finished_at timestamptz,
    outcome_code text,
    input_text text CHECK (octet_length(input_text) BETWEEN 1 AND 131072),
    worker_id text,
    execution_epoch bigint NOT NULL DEFAULT 0 CHECK (execution_epoch >= 0),
    lease_until timestamptz,
    deadline_at timestamptz,
    committed_context_revision bigint CHECK (committed_context_revision > 0),
    isolation_evidence text,
    PRIMARY KEY (tenant_id, project_id, workspace_id, id),
    UNIQUE (tenant_id, project_id, id),
    UNIQUE (tenant_id, project_id, workspace_id, session_id, request_key),
    FOREIGN KEY (tenant_id, project_id, workspace_id, session_id) REFERENCES a8s_pi_sessions
);
CREATE UNIQUE INDEX a8s_pi_active_run ON a8s_pi_runs (tenant_id, project_id, workspace_id, session_id)
    WHERE unresolved OR status IN ('accepted','running');
CREATE INDEX a8s_pi_queue ON a8s_pi_runs (tenant_id, project_id, workspace_id, created_at, id)
    WHERE status = 'accepted' AND input_text IS NOT NULL AND worker_id IS NULL;
ALTER TABLE a8s_pi_workspaces ADD CONSTRAINT a8s_pi_occupied_run
    FOREIGN KEY (tenant_id, project_id, id, occupied_run_id) REFERENCES a8s_pi_runs;

CREATE TABLE a8s_pi_workspace_requests (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    workspace_id text NOT NULL,
    kind text NOT NULL,
    owner_id text NOT NULL DEFAULT '',
    request_key text NOT NULL,
    fingerprint text NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    resource_id text NOT NULL,
    status text,
    PRIMARY KEY (tenant_id, project_id, workspace_id, kind, owner_id, request_key),
    FOREIGN KEY (tenant_id, project_id, workspace_id) REFERENCES a8s_pi_workspaces
);

CREATE TABLE a8s_pi_events (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    workspace_id text NOT NULL,
    id bigint NOT NULL CHECK (id > 0),
    session_id text,
    stream_seq bigint,
    run_id text,
    agent_version_id text NOT NULL,
    type text NOT NULL,
    message_id text,
    call_id text,
    payload jsonb,
    created_at timestamptz NOT NULL,
    private boolean NOT NULL DEFAULT false,
    context_generation bigint,
    context_revision bigint,
    context_entry_order bigint,
    native_entry bytea,
    CONSTRAINT a8s_pi_event_session_stream CHECK (stream_seq IS NULL OR (stream_seq > 0 AND session_id IS NOT NULL)),
    CONSTRAINT a8s_pi_native_entry CHECK (
        (type = 'pi.context_entry' AND private AND payload IS NULL AND run_id IS NOT NULL AND stream_seq IS NOT NULL
            AND context_generation IS NOT NULL AND context_generation > 0
            AND context_revision IS NOT NULL AND context_revision > 0
            AND context_entry_order IS NOT NULL AND context_entry_order > 0
            AND native_entry IS NOT NULL AND octet_length(native_entry) BETWEEN 1 AND 262144)
        OR (type <> 'pi.context_entry' AND context_generation IS NULL AND context_revision IS NULL
            AND context_entry_order IS NULL AND native_entry IS NULL)
    ),
    PRIMARY KEY (tenant_id, project_id, workspace_id, id),
    FOREIGN KEY (tenant_id, project_id, workspace_id, session_id) REFERENCES a8s_pi_sessions,
    FOREIGN KEY (tenant_id, project_id, workspace_id, run_id) REFERENCES a8s_pi_runs
);
CREATE INDEX a8s_pi_events_run ON a8s_pi_events (tenant_id, project_id, workspace_id, run_id, id);
CREATE INDEX a8s_pi_events_session ON a8s_pi_events (tenant_id, project_id, workspace_id, session_id, id);
CREATE UNIQUE INDEX a8s_pi_event_stream ON a8s_pi_events (tenant_id, project_id, workspace_id, session_id, stream_seq);
CREATE UNIQUE INDEX a8s_pi_native_entry_order
    ON a8s_pi_events (tenant_id, project_id, workspace_id, session_id, context_generation, context_entry_order)
    WHERE type = 'pi.context_entry';
CREATE INDEX a8s_pi_message_final ON a8s_pi_events (tenant_id, project_id, workspace_id, run_id, message_id)
    WHERE type = 'message.completed' AND NOT private;

-- Both streams reserve id and stream_seq while holding the same Workspace row.
-- A chunk can expire without retaining a second copy of the delta.
CREATE TABLE a8s_pi_event_chunks (
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    workspace_id text NOT NULL,
    id bigint NOT NULL CHECK (id > 0),
    session_id text NOT NULL,
    stream_seq bigint NOT NULL CHECK (stream_seq > 0),
    run_id text NOT NULL,
    message_id text NOT NULL CHECK (message_id <> ''),
    delta text NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, project_id, workspace_id, id),
    UNIQUE (tenant_id, project_id, workspace_id, session_id, stream_seq),
    FOREIGN KEY (tenant_id, project_id, workspace_id, session_id) REFERENCES a8s_pi_sessions,
    FOREIGN KEY (tenant_id, project_id, workspace_id, run_id) REFERENCES a8s_pi_runs
);
CREATE INDEX a8s_pi_chunks_run ON a8s_pi_event_chunks (tenant_id, project_id, workspace_id, run_id, id);
CREATE INDEX a8s_pi_chunks_session ON a8s_pi_event_chunks (tenant_id, project_id, workspace_id, session_id, id);
