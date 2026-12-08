-- Apply explicitly to a disposable lab database. Startup never installs schema.
BEGIN;
CREATE SCHEMA musicbrainz_updater;
CREATE TABLE musicbrainz_updater.control (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 paused boolean NOT NULL DEFAULT true,
 changed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO musicbrainz_updater.control(singleton) VALUES(true);
CREATE TABLE musicbrainz_updater.runs (
 id uuid PRIMARY KEY,
 occurrence text NOT NULL UNIQUE,
 mode text NOT NULL CHECK(mode='plan-only'),
 state text NOT NULL CHECK(state IN ('running','waiting','blocked','planned')),
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 4),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 next_attempt_at timestamptz,
 diagnostic text,
 plan jsonb,
 CHECK((state='waiting')=(next_attempt_at IS NOT NULL)),
 CHECK((state='planned')=(plan IS NOT NULL))
);
CREATE UNIQUE INDEX one_open_run ON musicbrainz_updater.runs((true))
 WHERE state IN ('running','waiting','blocked');
REVOKE ALL ON SCHEMA musicbrainz_updater FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA musicbrainz_updater FROM PUBLIC;
COMMIT;
