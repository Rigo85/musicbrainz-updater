BEGIN;
CREATE TABLE musicbrainz_updater.packages (
 schema_sequence integer NOT NULL CHECK(schema_sequence>0),
 sequence bigint NOT NULL CHECK(sequence>0),
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','transferring','waiting','blocked','downloaded')),
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 4),
 next_attempt_at timestamptz,
 diagnostic text,
 file_name text,
 partial_name text,
 sha256 text CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 bytes bigint CHECK(bytes>0),
 downloaded_at timestamptz,
 PRIMARY KEY(schema_sequence,sequence),
 CHECK((state='waiting')=(next_attempt_at IS NOT NULL)),
 CHECK(state<>'downloaded' OR (sha256 IS NOT NULL AND bytes IS NOT NULL AND file_name IS NOT NULL AND downloaded_at IS NOT NULL))
);
CREATE TABLE musicbrainz_updater.apply_batches (
 id uuid PRIMARY KEY,
 schema_sequence integer NOT NULL CHECK(schema_sequence>0),
 initial_sequence bigint NOT NULL CHECK(initial_sequence>=0),
 target_sequence bigint NOT NULL,
 last_sequence bigint NOT NULL,
 scope jsonb NOT NULL,
 state text NOT NULL DEFAULT 'prepared' CHECK(state IN ('prepared','applying','applied')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK(target_sequence>initial_sequence),
 CHECK(last_sequence BETWEEN initial_sequence AND target_sequence),
 CHECK(state<>'applied' OR last_sequence=target_sequence)
);
CREATE UNIQUE INDEX one_unfinished_apply_batch ON musicbrainz_updater.apply_batches((true)) WHERE state<>'applied';
CREATE TABLE musicbrainz_updater.packet_receipts (
 schema_sequence integer NOT NULL,
 sequence bigint NOT NULL,
 batch_id uuid NOT NULL REFERENCES musicbrainz_updater.apply_batches(id),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(schema_sequence,sequence),
 FOREIGN KEY(schema_sequence,sequence) REFERENCES musicbrainz_updater.packages(schema_sequence,sequence)
);
REVOKE ALL ON ALL TABLES IN SCHEMA musicbrainz_updater FROM PUBLIC;
COMMIT;
