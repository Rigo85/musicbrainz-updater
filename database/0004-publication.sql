BEGIN;
ALTER TABLE musicbrainz_updater.cycles DROP CONSTRAINT cycles_state_check;
ALTER TABLE musicbrainz_updater.cycles ADD CONSTRAINT cycles_state_check
 CHECK(state IN ('downloading','applying','needs_verification','blocked','published'));
ALTER TABLE musicbrainz_updater.cycles
 ADD COLUMN expected_profile jsonb,
 ADD COLUMN verification_attempts integer NOT NULL DEFAULT 0 CHECK(verification_attempts BETWEEN 0 AND 4),
 ADD COLUMN publication_generation uuid NOT NULL DEFAULT gen_random_uuid(),
 ADD COLUMN published_at timestamptz,
 ADD COLUMN validation_receipt jsonb,
 ADD CONSTRAINT cycle_publication_unique UNIQUE(publication_generation),
 ADD CONSTRAINT cycle_publication_complete CHECK(
   (state='published')=(published_at IS NOT NULL AND validation_receipt IS NOT NULL)),
 ADD CONSTRAINT cycle_publication_empty CHECK(
   state='published' OR (published_at IS NULL AND validation_receipt IS NULL));
DROP INDEX musicbrainz_updater.one_unpublished_cycle;
CREATE UNIQUE INDEX one_unpublished_cycle ON musicbrainz_updater.cycles((true)) WHERE state<>'published';
-- Old laboratory cycles deliberately have no baseline. Do not infer a trusted
-- pre-application profile from the current, already modified replica.
COMMIT;
