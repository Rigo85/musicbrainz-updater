-- Lab pipeline only. There is deliberately no publication command yet.
BEGIN;
CREATE TABLE musicbrainz_updater.cycles (
 id uuid PRIMARY KEY,
 occurrence text NOT NULL UNIQUE,
 schema_sequence integer NOT NULL CHECK(schema_sequence>0),
 initial_sequence bigint NOT NULL CHECK(initial_sequence>=0),
 target_sequence bigint NOT NULL,
 scope jsonb NOT NULL CHECK(jsonb_typeof(scope)='array'),
 state text NOT NULL DEFAULT 'downloading'
   CHECK(state IN ('downloading','applying','needs_verification','blocked')),
 apply_attempts integer NOT NULL DEFAULT 0 CHECK(apply_attempts BETWEEN 0 AND 4),
 next_attempt_at timestamptz,
 diagnostic text,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK(target_sequence>initial_sequence AND target_sequence-initial_sequence<=10000)
);
-- Applying successfully does not release this gate. Final publication is a
-- later unit; a second batch must not hide an unverified generation.
CREATE UNIQUE INDEX one_unpublished_cycle ON musicbrainz_updater.cycles((true));
REVOKE ALL ON musicbrainz_updater.cycles FROM PUBLIC;
COMMIT;
