"""Offline mbslave application to DISPOSABLE LOCAL LABS only.

This unit never publishes a ready profile. Final verification/publication and
real-replica scope/trigger compatibility must be implemented separately.
"""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import stat
import sys
from types import SimpleNamespace
from urllib.parse import urlsplit

from mirror_scope import EXCLUDED_TABLES, verify_scope_policy
from resource_guard import ResourceMonitor, checked_policy
import psycopg2
from psycopg2.extras import Json
from packet_validation import validate_packet, require_next, require_applied, PacketError, Limits

PIN = "10f05a9444a66613e8c88f5c7f638f86dd7342625fad4d2e73053667f156e1ec"
WRITER_LOCK = "hirmos-mb-sql-reader"
IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
EXCLUDED_SCHEMAS = frozenset({"cover_art_archive", "event_art_archive", "statistics", "documentation", "wikidocs"})



def lab_dsn(value):
    u = urlsplit(value)
    if u.scheme not in ("postgres", "postgresql") or u.hostname not in ("127.0.0.1", "localhost", "::1") or \
            not re.fullmatch(r"/musicbrainz_updater_test_[a-z0-9_]+", u.path) or u.query or u.fragment:
        raise PacketError("lab_target_required")
    return value


def connect_lab(value):
    db = psycopg2.connect(lab_dsn(value), connect_timeout=5, application_name="musicbrainz-updater-lab-applicator",
                          options="-c statement_timeout=30000 -c lock_timeout=2000 -c idle_in_transaction_session_timeout=30000")
    # PostgreSQL behind Docker reports its bridge address, not client loopback.
    # Validate the database name and server version before any mutation.
    try:
        verify_lab_connection(db)
        db.rollback()
        return db
    except BaseException:
        db.close()
        raise


def verify_lab_connection(db):
    with db.cursor() as c:
        c.execute("SELECT current_database(),current_setting('server_version_num')::int")
        name, version = c.fetchone()
        if not re.fullmatch(r"musicbrainz_updater_test_[a-z0-9_]+", name) or not 160000 <= version < 170000:
            raise PacketError("lab_server_required")


def load_upstream(path):
    name = "updater_pinned_mbslave"
    source = Path(path)
    if hashlib.sha256(source.read_bytes()).hexdigest() != PIN:
        raise PacketError("upstream_pin_mismatch")
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, source)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


def checked_scope(included):
    names = frozenset(included)
    if not names or "musicbrainz.replication_control" not in names:
        raise PacketError("checkpoint_scope_required")
    for name in names:
        parts = name.split(".")
        if len(parts) != 2 or parts[0] != "musicbrainz" or not IDENT.fullmatch(parts[1]) or name in EXCLUDED_TABLES:
            raise PacketError("invalid_scope")
    return names


def checkpoint(db):
    with db.cursor() as c:
        c.execute("SELECT current_schema_sequence,current_replication_sequence FROM musicbrainz.replication_control")
        rows = c.fetchall()
    if len(rows) != 1 or any(type(x) is not int for x in rows[0]):
        raise PacketError("invalid_checkpoint")
    return rows[0]


def prepare_batch(db, batch_id, schema, first, target, included):
    verify_lab_connection(db)
    scope = sorted(checked_scope(included))
    if type(first) is not int or type(target) is not int or first < 0 or target <= first or target-first > 10000:
        raise PacketError("invalid_batch_range")
    try:
        with db.cursor() as c:
            c.execute("SELECT paused FROM musicbrainz_updater.control WHERE singleton FOR UPDATE")
            if c.fetchone() != (False,):
                raise PacketError("paused")
            require_next(*checkpoint(db), schema, first+1)
            c.execute("""SELECT count(*) FROM musicbrainz_updater.packages
                WHERE schema_sequence=%s AND sequence>%s AND sequence<=%s AND state='downloaded'""", (schema, first, target))
            if c.fetchone()[0] != target-first:
                raise PacketError("incomplete_downloads")
            c.execute("""INSERT INTO musicbrainz_updater.apply_batches
                (id,schema_sequence,initial_sequence,target_sequence,last_sequence,scope)
                VALUES(%s,%s,%s,%s,%s,%s)""", (str(batch_id), schema, first, target, first, Json(scope)))
        db.commit()
    except BaseException:
        db.rollback()
        raise


class CheckedCursor:
    def __init__(self, cursor, scope):
        self.cursor = cursor
        self.scope = scope

    def __getattr__(self, name):
        return getattr(self.cursor, name)

    def execute(self, query, params=None):
        mutation = re.match(r"^(?:UPDATE|DELETE FROM|INSERT INTO) ([a-z_]+\.[a-z_][a-z0-9_]*)\b", query)
        if mutation and mutation[1] not in self.scope:
            raise PacketError("mutation_outside_scope")
        self.cursor.execute(query, params)
        if mutation and self.cursor.rowcount != 1:
            raise PacketError("unexpected_rowcount")
        return self

    def copy_expert(self, query, stream):
        if query not in ("COPY dbmirror2.pending_data FROM STDIN", "COPY dbmirror2.pending_keys FROM STDIN"):
            raise PacketError("unexpected_copy")
        return self.cursor.copy_expert(query, stream)


class CheckedConnection:
    def __init__(self, db, scope):
        self.db, self.scope, self.validated = db, scope, False

    def cursor(self):
        return CheckedCursor(self.db.cursor(), self.scope)

    def commit(self):
        if not self.validated:
            raise PacketError("commit_without_receipt")
        self.db.commit()


def staged_checks(db, scope, max_rows=200000, max_bytes=64*1024*1024):
    """Check before upstream builds all transactions in Python memory."""
    with db.cursor() as c:
        c.execute("""SELECT count(*),coalesce(sum(octet_length(coalesce(olddata::text,''))+
            octet_length(coalesce(newdata::text,''))),0) FROM dbmirror2.pending_data""")
        count, size = c.fetchone()
        if count > max_rows or size > max_bytes:
            raise PacketError("staging_budget_exceeded")
        c.execute("""SELECT p.tablename,p.op,p.olddata,p.newdata,k.keys FROM dbmirror2.pending_data p
            LEFT JOIN dbmirror2.pending_keys k ON k.tablename=p.tablename""")
        columns = {}
        while True:
            rows = c.fetchmany(500)
            if not rows:
                break
            for name, operation, old, new, keys in rows:
                if not re.fullmatch(r'(?:"?[a-z_][a-z0-9_]*"?\.)?"?[a-z_][a-z0-9_]*"?', name):
                    raise PacketError("invalid_table_name")
                parts = name.replace('"', '').split('.')
                full = name.replace('"', '') if len(parts) == 2 else 'musicbrainz.'+parts[0]
                schema, table = full.split('.')
                if operation not in ('i','u','d') or not isinstance(keys,list) or not keys:
                    raise PacketError("invalid_staged_operation")
                if schema in EXCLUDED_SCHEMAS or full in EXCLUDED_TABLES:
                    continue
                if full not in scope:
                    raise PacketError("table_outside_scope")
                if full not in columns:
                    with db.cursor() as meta:
                        meta.execute("""SELECT column_name FROM information_schema.columns
                            WHERE table_schema=%s AND table_name=%s""", (schema, table))
                        columns[full] = {r[0] for r in meta.fetchall()}
                fields = set(keys)
                for obj in (old,new):
                    if obj is not None:
                        if not isinstance(obj,dict):
                            raise PacketError("invalid_staged_values")
                        fields.update(obj)
                if not fields <= columns[full] or any(not IDENT.fullmatch(k) for k in fields):
                    raise PacketError("unknown_staged_column")
                if operation in ('d','u') and (not isinstance(old,dict) or not set(keys) <= old.keys()):
                    raise PacketError("missing_old_key")
                if operation in ('i','u') and (not isinstance(new,dict) or not new):
                    raise PacketError("missing_new_values")


from packet_signature import verify_signature

class Applicator:
    def __init__(self, dsn, upstream, cache, *, after_commit=None, storage=None, require_signatures=False, require_mirror_scope=False):
        self.dsn, self.upstream = lab_dsn(dsn), load_upstream(upstream)
        self.cache = Path(cache).resolve(strict=True)
        self.storage = checked_policy(storage) if storage is not None else None
        if self.storage and next(e['path'] for e in self.storage['filesystems'] if e['name'] == 'cache') != str(self.cache):
            raise PacketError('guard_configuration')
        self.require_mirror_scope = require_mirror_scope
        self.require_signatures = require_signatures
        self.monitor = None
        self.after_commit = after_commit  # injected crash boundary in tests; not CLI/config

    def apply(self, batch_id, *, preparation=None):
        """One finite attempt; rollback on error. Session lock survives packet commits."""
        db = connect_lab(self.dsn)
        locked = False
        self.monitor = ResourceMonitor(self.storage, db.cancel) if self.storage else None
        try:
            if self.monitor:
                self.monitor.start()
            with db.cursor() as c:
                c.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0))", (WRITER_LOCK,))
                locked = c.fetchone()[0]
                if not locked:
                    raise PacketError("writer_busy")
                # Preparation uses this same session lock: if Node dies before
                # the first packet, another child cannot race INSERT of the batch.
                if preparation is not None:
                    schema, initial, target, included = preparation
                    expected = (schema, initial, target, sorted(checked_scope(included)))
                    c.execute("""SELECT schema_sequence,initial_sequence,target_sequence,scope,state
                        FROM musicbrainz_updater.cycles WHERE id=%s""", (str(batch_id),))
                    cycle = c.fetchone()
                    if cycle is None or cycle[:4] != expected or cycle[4] != 'applying':
                        raise PacketError('cycle_request_mismatch')
                    c.execute("""SELECT schema_sequence,initial_sequence,target_sequence,scope
                        FROM musicbrainz_updater.apply_batches WHERE id=%s""", (str(batch_id),))
                    existing = c.fetchone()
                    if existing is None:
                        prepare_batch(db, batch_id, *expected)
                    elif existing != expected:
                        raise PacketError('cycle_request_mismatch')
                c.execute("SELECT paused FROM musicbrainz_updater.control WHERE singleton FOR UPDATE")
                if c.fetchone() != (False,):
                    raise PacketError("paused")
                c.execute("""SELECT schema_sequence,initial_sequence,target_sequence,last_sequence,scope,state
                    FROM musicbrainz_updater.apply_batches WHERE id=%s FOR UPDATE""", (str(batch_id),))
                row = c.fetchone()
                if row is None:
                    raise PacketError("unknown_batch")
                schema, initial, target, last, included, state = row
                scope = checked_scope(included)
                if self.require_mirror_scope: verify_scope_policy(db,scope)
                require_applied(*checkpoint(db),schema,last)
                # Reconcile durable receipts even when the caller missed COMMIT.
                c.execute("""SELECT sequence,p.sha256=r.sha256 FROM musicbrainz_updater.packet_receipts r
                    JOIN musicbrainz_updater.packages p USING(schema_sequence,sequence)
                    WHERE batch_id=%s ORDER BY sequence""", (str(batch_id),))
                receipts = c.fetchall()
                if receipts != [(n,True) for n in range(initial+1,last+1)]:
                    raise PacketError("receipt_checkpoint_mismatch")
                if state == 'applied':
                    db.rollback()
                    return {'state':'already_applied','sequence':last,'published':False}
                c.execute("UPDATE hirmos_mb_search.profile SET ready=false WHERE singleton")
                if c.rowcount != 1:
                    raise PacketError("invalid_profile")
                c.execute("UPDATE musicbrainz_updater.apply_batches SET state='applying',updated_at=clock_timestamp() WHERE id=%s",(str(batch_id),))
            db.commit()  # explicit maintenance marker; writer lock is session-scoped
            for seq in range(last+1,target+1):
                if self.monitor: self.monitor.check()
                with db.cursor() as c:
                    c.execute("SELECT paused FROM musicbrainz_updater.control WHERE singleton")
                    if c.fetchone() != (False,):
                        raise PacketError("paused")
                    c.execute("""SELECT file_name,sha256,bytes FROM musicbrainz_updater.packages
                        WHERE schema_sequence=%s AND sequence=%s AND state='downloaded'""",(schema,seq))
                    package = c.fetchone()
                    signature = None
                    proof_row = None
                    if self.require_signatures:
                        c.execute('''SELECT signature,signature_sha256,signer FROM musicbrainz_updater.packages
                            WHERE schema_sequence=%s AND sequence=%s''',(schema,seq))
                        proof_row = c.fetchone()
                        if proof_row is None or proof_row[0] is None: raise PacketError('signature_missing')
                        signature = bytes(proof_row[0])
                if package is None:
                    raise PacketError("missing_package")
                db.rollback()  # no idle transaction while validating files; session lock remains
                filename, digest, size = package
                if filename != f'{schema}-{seq}-{digest}.tar.bz2':
                    raise PacketError("invalid_packet_path")
                # A private anonymous copy avoids validate/apply TOCTOU and is
                # bounded by compressed packet limit; heavy temporary stays on cache disk.
                import tempfile
                with tempfile.TemporaryFile(dir=self.cache) as frozen:
                    fd = os.open(self.cache/filename,os.O_RDONLY|os.O_NOFOLLOW)
                    with os.fdopen(fd,'rb') as source:
                        s = os.fstat(source.fileno())
                        if not stat.S_ISREG(s.st_mode) or s.st_size != size or size > Limits().compressed:
                            raise PacketError("invalid_packet_file")
                        copied = 0
                        while chunk := source.read(65536):
                            copied += len(chunk)
                            if copied > size:
                                raise PacketError("packet_changed")
                            frozen.write(chunk)
                    proof = None
                    if self.require_signatures:
                        proof = verify_signature(frozen,signature)
                        if (proof['signatureSha256'],proof['signer']) != proof_row[1:]:
                            raise PacketError('signature_invalid')
                    valid = validate_packet(frozen,schema,expected_sequence=seq)
                    if valid['sha256'] != digest or valid['compressedBytes'] != size:
                        raise PacketError("packet_hash_mismatch")
                    self._apply_packet(db,scope,batch_id,schema,seq,digest,frozen,proof)
            with db.cursor() as c:
                require_applied(*checkpoint(db),schema,target)
                c.execute("""UPDATE musicbrainz_updater.apply_batches SET state='applied',updated_at=clock_timestamp()
                    WHERE id=%s AND last_sequence=%s""",(str(batch_id),target))
                if c.rowcount != 1:
                    raise PacketError("batch_checkpoint_mismatch")
            if self.monitor: self.monitor.check()
            db.commit()
            return {'state':'applied','sequence':target,'published':False}
        except BaseException:
            db.rollback()
            if self.monitor and self.monitor.failure:
                raise PacketError(self.monitor.failure) from None
            raise
        finally:
            if self.monitor: self.monitor.close()
            if locked and not db.closed:
                try:
                    with db.cursor() as c:
                        c.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))",(WRITER_LOCK,))
                    db.commit()
                except psycopg2.Error:
                    pass
            db.close()

    def _apply_packet(self,db,scope,batch,schema,seq,digest,stream,proof=None):
        if self.monitor: self.monitor.check()
        require_next(*checkpoint(db),schema,seq)
        proxy = CheckedConnection(db,scope)
        config = SimpleNamespace(schemas=SimpleNamespace(name=lambda s:s))
        outer = self
        class Hook(outer.upstream.ReplicationHook):
            def begin(self, replication_seq):
                if replication_seq != seq:
                    raise PacketError('unexpected_packet_sequence')
                require_next(*checkpoint(db),schema,seq)
                staged_checks(db,scope)
            def before_commit(self):
                if outer.monitor: outer.monitor.check()
                if outer.require_mirror_scope: verify_scope_policy(db,scope)
                require_applied(*checkpoint(db),schema,seq)
                with db.cursor() as c:
                    if proof:
                        c.execute("""INSERT INTO musicbrainz_updater.packet_receipts
                            (schema_sequence,sequence,batch_id,sha256,signature_sha256,signer)
                            VALUES(%s,%s,%s,%s,%s,%s)""",
                            (schema,seq,str(batch),digest,proof['signatureSha256'],proof['signer']))
                    else: c.execute("""INSERT INTO musicbrainz_updater.packet_receipts
                        (schema_sequence,sequence,batch_id,sha256) VALUES(%s,%s,%s,%s)""",(schema,seq,str(batch),digest))
                    c.execute("""UPDATE musicbrainz_updater.apply_batches SET last_sequence=%s,updated_at=clock_timestamp()
                        WHERE id=%s AND last_sequence=%s AND state='applying'""",(seq,str(batch),seq-1))
                    if c.rowcount != 1:
                        raise PacketError('batch_checkpoint_mismatch')
                proxy.validated = True
            def after_commit(self):
                if outer.after_commit:
                    outer.after_commit(seq)
        stream.seek(0)
        self.upstream.process_tar(stream,proxy,config,EXCLUDED_SCHEMAS,
            {t.split('.')[1] for t in EXCLUDED_TABLES},schema,seq,Hook(config,proxy,'musicbrainz'))
