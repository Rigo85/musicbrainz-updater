"""Offline validation only. Never imports mbslave or connects to PostgreSQL."""
from dataclasses import dataclass
import bz2
import hashlib
import re
import tarfile


class PacketError(ValueError):
    pass


@dataclass(frozen=True)
class Limits:
    compressed: int = 256 * 1024 * 1024
    expanded: int = 1024 * 1024 * 1024
    member: int = 768 * 1024 * 1024


class LimitedReader:
    def __init__(self, stream, limit):
        self.stream = stream
        self.remaining = limit

    def read(self, size=-1):
        # Never ask bz2 for an unbounded decompression, even for tar metadata.
        size = min(65536 if size < 0 else size, self.remaining + 1)
        data = self.stream.read(size)
        self.remaining -= len(data)
        if self.remaining < 0:
            raise PacketError("expanded_size_limit")
        return data


REQUIRED = {"SCHEMA_SEQUENCE", "REPLICATION_SEQUENCE", "DBMIRROR_VERSION", "mbdump/pending_data", "mbdump/pending_keys"}
OPTIONAL = {"TIMESTAMP", "COPYING", "README", "mbdump/pending_ts"}


def validate_packet(stream, expected_schema: int, limits=Limits(), expected_sequence=None):
    if type(expected_schema) is not int or expected_schema < 1:
        raise PacketError("invalid_schema")
    if min(limits.compressed, limits.expanded, limits.member) <= 0:
        raise PacketError("invalid_limits")
    stream.seek(0)
    digest = hashlib.sha256()
    compressed = 0
    while chunk := stream.read(65536):
        compressed += len(chunk)
        if compressed > limits.compressed:
            raise PacketError("compressed_size_limit")
        digest.update(chunk)
    stream.seek(0)
    members = {}
    schema = None
    sequence = None
    mirror_version = None
    try:
        with bz2.BZ2File(stream, "rb") as decoded:
            bounded = LimitedReader(decoded, limits.expanded)
            with tarfile.open(fileobj=bounded, mode="r|") as archive:
                for entry in archive:
                    if entry.name in members:
                        raise PacketError("duplicate_member")
                    if entry.pax_headers:
                        raise PacketError("extended_header_not_supported")
                    if entry.isdir() and entry.name.rstrip("/") == "mbdump":
                        members[entry.name] = 0
                        continue
                    if entry.type not in (tarfile.REGTYPE, tarfile.AREGTYPE) or entry.name not in REQUIRED | OPTIONAL:
                        raise PacketError("unexpected_member")
                    if entry.size > limits.member:
                        raise PacketError("member_size_limit")
                    if entry.name in {"SCHEMA_SEQUENCE", "REPLICATION_SEQUENCE", "DBMIRROR_VERSION", "TIMESTAMP"} and entry.size > 128:
                        raise PacketError("metadata_size_limit")
                    if entry.name in {"COPYING", "README"} and entry.size > 65536:
                        raise PacketError("metadata_size_limit")
                    members[entry.name] = entry.size
                    member = archive.extractfile(entry)
                    if member is None:
                        raise PacketError("missing_member_data")
                    if entry.name in {"SCHEMA_SEQUENCE", "REPLICATION_SEQUENCE", "DBMIRROR_VERSION"}:
                        text = member.read().strip()
                        if not re.fullmatch(rb"[0-9]{1,16}", text):
                            raise PacketError("invalid_schema")
                        if entry.name == "SCHEMA_SEQUENCE":schema = int(text)
                        elif entry.name == "REPLICATION_SEQUENCE":sequence = int(text)
                        else:mirror_version = int(text)
                    else:
                        while member.read(65536):
                            pass
            # Consume remaining padding/trailer and validate compressed stream EOF.
            while bounded.read(65536):
                pass
    except (OSError, EOFError, tarfile.TarError) as error:
        raise PacketError("invalid_archive") from error
    if not REQUIRED <= members.keys():
        raise PacketError("missing_required_member")
    if schema != expected_schema:
        raise PacketError("schema_mismatch")
    if mirror_version != 2:
        raise PacketError("unsupported_mirror_version")
    if sequence is None or not 0 < sequence <= 2**53-1 or expected_sequence is not None and sequence != expected_sequence:
        raise PacketError("packet_sequence_mismatch")
    return {"sha256": digest.hexdigest(), "compressedBytes": compressed, "sequence":sequence, "mirrorVersion":mirror_version,
            "schema": schema, "members": members}


def require_next(current_schema: int, current_sequence: int, expected_schema: int, packet_sequence: int):
    values = (current_schema, current_sequence, expected_schema, packet_sequence)
    if any(type(v) is not int for v in values) or min(values) < 0 or packet_sequence < 1:
        raise PacketError("invalid_checkpoint")
    if current_schema != expected_schema:
        raise PacketError("schema_mismatch")
    if current_sequence != packet_sequence - 1:
        raise PacketError("sequence_not_next")


def require_applied(current_schema: int, current_sequence: int, expected_schema: int, packet_sequence: int):
    if any(type(v) is not int for v in (current_schema, current_sequence, expected_schema, packet_sequence)):
        raise PacketError("invalid_checkpoint")
    if current_schema != expected_schema or current_sequence != packet_sequence:
        raise PacketError("checkpoint_not_applied")
