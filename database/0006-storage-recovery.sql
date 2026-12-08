BEGIN;
CREATE TABLE musicbrainz_updater.recovery_events (
 request_key text PRIMARY KEY,
 check_id uuid NOT NULL REFERENCES musicbrainz_updater.checks(id),
 policy_hash text NOT NULL CHECK(policy_hash ~ '^[a-f0-9]{64}$'),
 action text NOT NULL CHECK(action='recover_storage'),
 before_state jsonb NOT NULL,
 after_state jsonb NOT NULL,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON musicbrainz_updater.recovery_events FROM PUBLIC;
COMMIT;
