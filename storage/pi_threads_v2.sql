-- Upgrade the ecd25a2 Pi Platform schema using psql -X -f pi_threads_v2.sql.
-- Stop the old durable gateway and workers before applying this transaction.
-- Existing connections must release their locks before the migration can begin.
\set ON_ERROR_STOP on

BEGIN;
SET LOCAL search_path TO public;

LOCK TABLE a8s_pi_workspaces, a8s_pi_sessions, a8s_pi_runs, a8s_pi_events
    IN ACCESS EXCLUSIVE MODE NOWAIT;

DO $migration$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM a8s_pi_runs r
        JOIN a8s_pi_workspaces w
          ON (w.tenant_id, w.project_id, w.id) = (r.tenant_id, r.project_id, r.workspace_id)
        WHERE w.durable AND r.lease_until > clock_timestamp()
    ) THEN
        RAISE EXCEPTION 'a durable Pi Run still holds a valid lease';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM a8s_pi_sessions s
        JOIN a8s_pi_workspaces w
          ON (w.tenant_id, w.project_id, w.id) = (s.tenant_id, s.project_id, s.workspace_id)
        WHERE NOT w.durable AND s.context_jsonl IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'a non-durable Pi Session has a native snapshot';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM a8s_pi_events e
        JOIN a8s_pi_workspaces w
          ON (w.tenant_id, w.project_id, w.id) = (e.tenant_id, e.project_id, e.workspace_id)
        LEFT JOIN a8s_pi_runs r
          ON (r.tenant_id, r.project_id, r.workspace_id, r.id) =
             (e.tenant_id, e.project_id, e.workspace_id, e.run_id)
        WHERE w.durable AND (
            r.id IS NULL OR e.session_id IS DISTINCT FROM r.session_id
            OR e.agent_version_id IS DISTINCT FROM r.agent_version_id
            OR e.id > w.last_event_id
        )
    ) THEN
        RAISE EXCEPTION 'a durable Pi event has an inconsistent Run, Session, version or cursor';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM a8s_pi_events e
        JOIN a8s_pi_workspaces w
          ON (w.tenant_id, w.project_id, w.id) = (e.tenant_id, e.project_id, e.workspace_id)
        WHERE w.durable AND e.type = 'message.delta' AND (
            e.private OR jsonb_typeof(e.payload->'messageId') IS DISTINCT FROM 'string'
            OR e.payload->>'messageId' = ''
            OR jsonb_typeof(e.payload->'text') IS DISTINCT FROM 'string'
        )
    ) THEN
        RAISE EXCEPTION 'a durable Pi message delta has no public message ID or text';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM a8s_pi_sessions s
        JOIN a8s_pi_workspaces w
          ON (w.tenant_id, w.project_id, w.id) = (s.tenant_id, s.project_id, s.workspace_id)
        WHERE w.durable AND s.context_jsonl IS NOT NULL AND NOT EXISTS (
            SELECT 1
            FROM a8s_pi_runs r
            WHERE (r.tenant_id, r.project_id, r.workspace_id, r.session_id) =
                  (s.tenant_id, s.project_id, s.workspace_id, s.id)
              AND r.committed_context_revision = s.context_revision
            HAVING count(*) = 1 AND count(*) FILTER (
                WHERE r.status = 'completed' AND r.finished_at IS NOT NULL
                  AND r.agent_version_id = s.agent_version_id AND r.input_text IS NOT NULL
            ) = 1
        )
    ) THEN
        RAISE EXCEPTION 'a durable Pi snapshot has no unique matching completed Run';
    END IF;
END
$migration$;

ALTER TABLE a8s_pi_sessions
    ADD COLUMN context_generation bigint NOT NULL DEFAULT 0 CHECK (context_generation >= 0),
    ADD COLUMN last_stream_seq bigint NOT NULL DEFAULT 0 CHECK (last_stream_seq >= 0);

ALTER TABLE a8s_pi_runs ADD COLUMN actor_id text;

ALTER TABLE a8s_pi_events
    ADD COLUMN stream_seq bigint,
    ADD COLUMN message_id text,
    ADD COLUMN call_id text,
    ADD COLUMN context_generation bigint,
    ADD COLUMN context_revision bigint,
    ADD COLUMN context_entry_order bigint,
    ADD COLUMN native_entry bytea;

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

-- Number the existing event stream before moving deltas. Public IDs stay
-- intact in either table so a cursor from the old stream can still resume.
WITH ranked AS (
    SELECT e.tenant_id, e.project_id, e.workspace_id, e.id,
           row_number() OVER (
               PARTITION BY e.tenant_id, e.project_id, e.workspace_id, e.session_id
               ORDER BY e.id
           ) AS stream_seq
    FROM a8s_pi_events e
    JOIN a8s_pi_workspaces w
      ON (w.tenant_id, w.project_id, w.id) = (e.tenant_id, e.project_id, e.workspace_id)
    WHERE w.durable
)
UPDATE a8s_pi_events e
SET stream_seq = ranked.stream_seq,
    message_id = COALESCE(CASE WHEN e.type = 'message.completed' THEN NULLIF(e.payload->>'id', '') END,
                          NULLIF(e.payload->>'messageId', '')),
    call_id = COALESCE(NULLIF(e.payload->>'toolCallId', ''), NULLIF(e.payload->>'callId', ''))
FROM ranked
WHERE (e.tenant_id, e.project_id, e.workspace_id, e.id) =
      (ranked.tenant_id, ranked.project_id, ranked.workspace_id, ranked.id);

WITH stream_ends AS (
    SELECT tenant_id, project_id, workspace_id, session_id, max(stream_seq) AS last_seq
    FROM a8s_pi_events
    WHERE stream_seq IS NOT NULL
    GROUP BY tenant_id, project_id, workspace_id, session_id
)
UPDATE a8s_pi_sessions s
SET last_stream_seq = ends.last_seq
FROM stream_ends ends
WHERE (s.tenant_id, s.project_id, s.workspace_id, s.id) =
      (ends.tenant_id, ends.project_id, ends.workspace_id, ends.session_id);

WITH moved AS (
    DELETE FROM a8s_pi_events e
    USING a8s_pi_workspaces w
    WHERE (w.tenant_id, w.project_id, w.id) = (e.tenant_id, e.project_id, e.workspace_id)
      AND w.durable AND e.type = 'message.delta'
    RETURNING e.tenant_id, e.project_id, e.workspace_id, e.id, e.session_id,
              e.stream_seq, e.run_id, e.message_id, e.payload->>'text' AS delta, e.created_at
)
INSERT INTO a8s_pi_event_chunks
    (tenant_id, project_id, workspace_id, id, session_id, stream_seq, run_id, message_id, delta, created_at)
SELECT tenant_id, project_id, workspace_id, id, session_id, stream_seq, run_id, message_id, delta, created_at
FROM moved;

-- Store each legacy snapshot as a generation-one baseline, preserving bytes
-- even where a fragment boundary crosses a JSONL line or UTF-8 character.
WITH fragments AS (
    SELECT s.tenant_id, s.project_id, s.workspace_id, s.id AS session_id,
           r.id AS run_id, r.agent_version_id, r.finished_at, s.context_revision,
           part.entry_order, s.last_stream_seq + part.entry_order AS stream_seq,
           w.last_event_id + row_number() OVER (
               PARTITION BY s.tenant_id, s.project_id, s.workspace_id
               ORDER BY s.id COLLATE "C", part.entry_order
           ) AS id,
           substring(s.context_jsonl, (part.entry_order - 1) * 262144 + 1, 262144) AS native_entry
    FROM a8s_pi_sessions s
    JOIN a8s_pi_workspaces w
      ON (w.tenant_id, w.project_id, w.id) = (s.tenant_id, s.project_id, s.workspace_id)
    JOIN a8s_pi_runs r
      ON (r.tenant_id, r.project_id, r.workspace_id, r.session_id) =
         (s.tenant_id, s.project_id, s.workspace_id, s.id)
     AND r.committed_context_revision = s.context_revision
    CROSS JOIN LATERAL generate_series(
        1, (octet_length(s.context_jsonl) + 262143) / 262144
    ) AS part(entry_order)
    WHERE w.durable AND s.context_jsonl IS NOT NULL
)
INSERT INTO a8s_pi_events
    (tenant_id, project_id, workspace_id, id, session_id, stream_seq,
     run_id, agent_version_id, type, created_at, private,
     context_generation, context_revision, context_entry_order, native_entry)
SELECT tenant_id, project_id, workspace_id, id, session_id, stream_seq,
       run_id, agent_version_id, 'pi.context_entry', finished_at, true,
       1, context_revision, entry_order, native_entry
FROM fragments;

UPDATE a8s_pi_sessions s
SET context_generation = 1,
    last_stream_seq = s.last_stream_seq + (octet_length(s.context_jsonl) + 262143) / 262144
FROM a8s_pi_workspaces w
WHERE (w.tenant_id, w.project_id, w.id) = (s.tenant_id, s.project_id, s.workspace_id)
  AND w.durable AND s.context_jsonl IS NOT NULL;

WITH workspace_ends AS (
    SELECT tenant_id, project_id, workspace_id, max(id) AS last_id
    FROM a8s_pi_events
    WHERE type = 'pi.context_entry'
    GROUP BY tenant_id, project_id, workspace_id
)
UPDATE a8s_pi_workspaces w
SET last_event_id = ends.last_id
FROM workspace_ends ends
WHERE (w.tenant_id, w.project_id, w.id) = (ends.tenant_id, ends.project_id, ends.workspace_id)
  AND w.durable;

DO $migration$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM a8s_pi_sessions s
        JOIN a8s_pi_workspaces w
          ON (w.tenant_id, w.project_id, w.id) = (s.tenant_id, s.project_id, s.workspace_id)
        WHERE w.durable AND s.context_jsonl IS NOT NULL AND s.context_jsonl IS DISTINCT FROM (
            SELECT string_agg(e.native_entry, ''::bytea ORDER BY e.context_entry_order)
            FROM a8s_pi_events e
            WHERE (e.tenant_id, e.project_id, e.workspace_id, e.session_id) =
                  (s.tenant_id, s.project_id, s.workspace_id, s.id)
              AND e.type = 'pi.context_entry' AND e.context_generation = s.context_generation
              AND e.context_revision = s.context_revision
        )
    ) THEN
        RAISE EXCEPTION 'a migrated Pi snapshot does not match its source bytes';
    END IF;
END
$migration$;

ALTER TABLE a8s_pi_sessions
    DROP COLUMN context_jsonl,
    ADD CONSTRAINT a8s_pi_session_context CHECK (
        (context_revision = 0 AND context_generation = 0 AND context_leaf_id IS NULL)
        OR (context_revision > 0 AND context_generation > 0)
    );

ALTER TABLE a8s_pi_events
    ADD CONSTRAINT a8s_pi_event_session_stream CHECK (
        stream_seq IS NULL OR (stream_seq > 0 AND session_id IS NOT NULL)
    ),
    ADD CONSTRAINT a8s_pi_native_entry CHECK (
        (type = 'pi.context_entry' AND private AND payload IS NULL AND run_id IS NOT NULL
         AND stream_seq IS NOT NULL
         AND context_generation IS NOT NULL AND context_generation > 0
         AND context_revision IS NOT NULL AND context_revision > 0
         AND context_entry_order IS NOT NULL AND context_entry_order > 0
         AND native_entry IS NOT NULL AND octet_length(native_entry) BETWEEN 1 AND 262144)
        OR (type <> 'pi.context_entry' AND context_generation IS NULL AND context_revision IS NULL
            AND context_entry_order IS NULL AND native_entry IS NULL)
    );

CREATE UNIQUE INDEX a8s_pi_event_stream
    ON a8s_pi_events (tenant_id, project_id, workspace_id, session_id, stream_seq);
CREATE UNIQUE INDEX a8s_pi_native_entry_order
    ON a8s_pi_events (tenant_id, project_id, workspace_id, session_id, context_generation, context_entry_order)
    WHERE type = 'pi.context_entry';
CREATE INDEX a8s_pi_message_final
    ON a8s_pi_events (tenant_id, project_id, workspace_id, run_id, message_id)
    WHERE type = 'message.completed' AND NOT private;
CREATE INDEX a8s_pi_chunks_run
    ON a8s_pi_event_chunks (tenant_id, project_id, workspace_id, run_id, id);
CREATE INDEX a8s_pi_chunks_session
    ON a8s_pi_event_chunks (tenant_id, project_id, workspace_id, session_id, id);

COMMIT;
