-- Synthetic reader contract; not an installer for a full MusicBrainz replica.
SET search_path=pg_catalog;
CREATE TABLE musicbrainz.artist_alias(id integer PRIMARY KEY,name text NOT NULL);
CREATE TABLE musicbrainz.artist_credit_name(id integer PRIMARY KEY,name text NOT NULL);
CREATE TABLE musicbrainz.release(id integer PRIMARY KEY,name text NOT NULL);
CREATE FUNCTION musicbrainz.musicbrainz_unaccent(value text) RETURNS text
 LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$ SELECT value $$;
CREATE FUNCTION hirmos_mb_search.key_v1(value text) RETURNS text
 LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$ SELECT lower(value) $$;
CREATE FUNCTION hirmos_mb_search.album_key_v1(value text) RETURNS text
 LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$ SELECT lower(value) $$;
CREATE INDEX hirmos_artist_name_v1 ON musicbrainz.artist(hirmos_mb_search.key_v1(name));
CREATE INDEX hirmos_artist_alias_v1 ON musicbrainz.artist_alias(hirmos_mb_search.key_v1(name));
CREATE INDEX hirmos_artist_credit_v1 ON musicbrainz.artist_credit_name(hirmos_mb_search.key_v1(name));
CREATE INDEX hirmos_release_name_v1 ON musicbrainz.release(hirmos_mb_search.album_key_v1(name));
DROP TABLE hirmos_mb_search.profile;
CREATE TABLE hirmos_mb_search.profile(
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),revision text NOT NULL,
 generation uuid NOT NULL DEFAULT gen_random_uuid(),schema_sequence integer NOT NULL,
 replication_sequence bigint NOT NULL,ready boolean NOT NULL,function_hashes jsonb NOT NULL,
 index_hashes jsonb NOT NULL,collation_version text,installed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO hirmos_mb_search.profile(revision,schema_sequence,replication_sequence,ready,function_hashes,index_hashes,collation_version)
 SELECT 'mb-sql-v1',31,100,true,
 (SELECT jsonb_object_agg(p.oid::regprocedure::text,md5(pg_get_functiondef(p.oid))) FROM pg_proc p
 WHERE p.oid IN ('hirmos_mb_search.key_v1(text)'::regprocedure,'hirmos_mb_search.album_key_v1(text)'::regprocedure,'musicbrainz.musicbrainz_unaccent(text)'::regprocedure)),
 (SELECT jsonb_object_agg(c.relname,md5(pg_get_indexdef(c.oid))) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='musicbrainz' AND c.relname IN ('hirmos_artist_name_v1','hirmos_artist_alias_v1','hirmos_artist_credit_v1','hirmos_release_name_v1')),
 pg_database_collation_actual_version(d.oid) FROM pg_database d WHERE d.datname=current_database();
