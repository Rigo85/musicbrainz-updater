BEGIN;
CREATE TABLE musicbrainz_updater.mirror_scope_policy (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 manifest jsonb NOT NULL CHECK(jsonb_typeof(manifest)='object'),
 manifest_hash text NOT NULL CHECK(manifest_hash ~ '^[a-f0-9]{64}$'),
 installed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
COMMIT;
