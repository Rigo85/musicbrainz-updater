import bz2
import io
import tarfile
import unittest
from packet_validation import validate_packet, require_next, require_applied, Limits, PacketError


def packet(entries=None):
    entries = entries if entries is not None else [
        ("SCHEMA_SEQUENCE", b"31\n"), ("REPLICATION_SEQUENCE", b"101"), ("DBMIRROR_VERSION", b"2"), ("TIMESTAMP", b"2026-12-07 00:00:00"),
        ("mbdump/pending_data", b"data"), ("mbdump/pending_keys", b"keys")]
    result = io.BytesIO()
    with tarfile.open(fileobj=result, mode="w", format=tarfile.USTAR_FORMAT) as archive:
        for name, data in entries:
            entry = tarfile.TarInfo(name)
            if data is None:
                entry.type = tarfile.SYMTYPE
                entry.linkname = "/outside"
                archive.addfile(entry)
            else:
                entry.size = len(data)
                archive.addfile(entry, io.BytesIO(data))
    return io.BytesIO(bz2.compress(result.getvalue()))


class PacketTests(unittest.TestCase):
    def test_valid_packet_and_hash(self):
        result = validate_packet(packet(), 31)
        self.assertEqual(result["schema"], 31)
        self.assertEqual(len(result["sha256"]), 64)
        self.assertEqual(result, validate_packet(packet(), 31))

    def test_missing_schema_or_staging_members(self):
        for name in ["SCHEMA_SEQUENCE", "mbdump/pending_data", "mbdump/pending_keys"]:
            entries = [(n, b"31") for n in ["SCHEMA_SEQUENCE", "mbdump/pending_data", "mbdump/pending_keys"] if n != name]
            with self.assertRaisesRegex(PacketError, "missing_required_member"):
                validate_packet(packet(entries), 31)

    def test_duplicates_paths_links_and_unknown_members(self):
        cases = [[("SCHEMA_SEQUENCE", b"31"), ("SCHEMA_SEQUENCE", b"31")],
                 [("../../escape", b"x")], [("SCHEMA_SEQUENCE", None)], [("unexpected", b"x")]]
        for entries in cases:
            with self.assertRaises(PacketError):
                validate_packet(packet(entries), 31)

    def test_schema_is_checked_even_if_it_appears_after_data(self):
        entries = [("mbdump/pending_data", b"x"), ("mbdump/pending_keys", b"x"), ("REPLICATION_SEQUENCE", b"101"), ("DBMIRROR_VERSION", b"2"), ("SCHEMA_SEQUENCE", b"32")]
        with self.assertRaisesRegex(PacketError, "schema_mismatch"):
            validate_packet(packet(entries), 31)

    def test_compressed_expanded_and_member_limits(self):
        for limits in [Limits(compressed=5), Limits(expanded=100), Limits(member=2)]:
            with self.assertRaises(PacketError):
                validate_packet(packet(), 31, limits)

    def test_truncated_corrupt_and_not_bzip(self):
        valid = packet().getvalue()
        for contents in [valid[:-12], b"not a bzip", valid[:10]]:
            with self.assertRaises(PacketError):
                validate_packet(io.BytesIO(contents), 31)

    def test_feed_auxiliary_members_and_packet_sequence(self):
        entries=[("SCHEMA_SEQUENCE", b"31"), ("REPLICATION_SEQUENCE", b"101"),
                 ("DBMIRROR_VERSION", b"2"), ("mbdump/pending_data", b"data"),
                 ("mbdump/pending_keys", b"keys"), ("mbdump/pending_ts", b"timestamps"),
                 ("COPYING", b"license"), ("README", b"readme")]
        self.assertEqual(validate_packet(packet(entries),31,expected_sequence=101)['sequence'],101)
        with self.assertRaisesRegex(PacketError,"packet_sequence_mismatch"):
            validate_packet(packet(entries),31,expected_sequence=102)
        entries[2]=("DBMIRROR_VERSION",b"1")
        with self.assertRaisesRegex(PacketError,"unsupported_mirror_version"):
            validate_packet(packet(entries),31)

    def test_sequence_precondition_catches_skips_and_replays(self):
        require_next(31, 100, 31, 101)
        for current in [99, 101, 102]:
            with self.assertRaisesRegex(PacketError, "sequence_not_next"):
                require_next(31, current, 31, 101)
        with self.assertRaisesRegex(PacketError, "schema_mismatch"):
            require_next(30, 100, 31, 101)

    def test_final_checkpoint_must_match_but_does_not_replace_precondition(self):
        require_applied(31, 101, 31, 101)
        for schema, sequence in [(30, 101), (31, 100), (31, 102)]:
            with self.assertRaises(PacketError):
                require_applied(schema, sequence, 31, 101)
        # Even a correct final checkpoint cannot authorize a preceding gap.
        with self.assertRaises(PacketError):
            require_next(31, 99, 31, 101)


if __name__ == "__main__":
    unittest.main()
