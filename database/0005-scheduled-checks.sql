BEGIN;
CREATE TABLE musicbrainz_updater.checks (
 id uuid PRIMARY KEY,
 occurrence text NOT NULL UNIQUE,
 state text NOT NULL DEFAULT 'discovering' CHECK(state IN ('discovering','running','completed','blocked')),
 schema_sequence integer NOT NULL CHECK(schema_sequence>0),
 initial_sequence bigint NOT NULL CHECK(initial_sequence>=0),
 scope jsonb NOT NULL CHECK(jsonb_typeof(scope)='array'),
 discovery_attempts integer NOT NULL DEFAULT 0 CHECK(discovery_attempts BETWEEN 0 AND 4),
 execution_failures integer NOT NULL DEFAULT 0 CHECK(execution_failures BETWEEN 0 AND 4),
 next_attempt_at timestamptz,
 target_sequence bigint CHECK(target_sequence>=initial_sequence),
 remote_info jsonb,
 cycle_id uuid REFERENCES musicbrainz_updater.cycles(id),
 result text CHECK(result IN ('published','up_to_date')),
 receipt jsonb,
 diagnostic text,
 last_latency_ms integer CHECK(last_latency_ms>=0),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 completed_at timestamptz,
 CHECK((target_sequence IS NULL)=(remote_info IS NULL)),
 CHECK(state NOT IN ('running','completed') OR target_sequence IS NOT NULL),
 CHECK((state='completed')=(result IS NOT NULL AND receipt IS NOT NULL AND completed_at IS NOT NULL)),
 CHECK(state='completed' OR (result IS NULL AND receipt IS NULL AND completed_at IS NULL))
);
CREATE UNIQUE INDEX one_unfinished_check ON musicbrainz_updater.checks((true)) WHERE state<>'completed';
REVOKE ALL ON musicbrainz_updater.checks FROM PUBLIC;
COMMIT;
