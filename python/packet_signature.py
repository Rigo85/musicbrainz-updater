"""Offline detached signatures. No key discovery, agents or user keyrings."""
import hashlib
import os
from pathlib import Path
import stat
import subprocess
import tempfile
from packet_validation import PacketError, Limits

FINGERPRINT = 'D5E63B4BDCCE195642948684B8FC2375C777580F'
KEYRING = Path(__file__).resolve().parent.parent/'keys/musicbrainz.gpg'
MAX_SIGNATURE = 65536
CODES = frozenset({'signature_missing', 'signature_invalid', 'signature_keyring',
                   'signature_timeout', 'signature_unavailable', 'signature_packet'})


def verified_status(status, expected=FINGERPRINT):
    valid = []
    for line in status.splitlines():
        parts = line.split()
        if len(parts) < 2 or parts[0] != '[GNUPG:]':
            continue
        if parts[1] in {'BADSIG','ERRSIG','EXPSIG','EXPKEYSIG','REVKEYSIG','NO_PUBKEY','NODATA','FAILURE'}:
            raise PacketError('signature_invalid')
        if parts[1] == 'VALIDSIG':
            # signing fingerprint, date, timestamp, expiry, version, reserved,
            # public-key algorithm, digest algorithm, class, primary fingerprint
            fields = parts[2:]
            if (len(fields) != 10 or fields[9] != expected or
                    fields[7] not in {'8','9','10','11'} or fields[8] != '00'):
                raise PacketError('signature_invalid')
            valid.append(fields[9])
    if valid != [expected]:
        raise PacketError('signature_invalid')
    return expected


def verify_signature(stream, signature, *, keyring=KEYRING, fingerprint=FINGERPRINT):
    """Verify exact frozen bytes. Optional trust anchor is for isolated tests only;
    the runtime never accepts it from configuration or a packet."""
    if not isinstance(signature, bytes) or not 0 < len(signature) <= MAX_SIGNATURE:
        raise PacketError('signature_missing')
    # Applicator supplies a just-written anonymous buffered file. Flush before
    # inspecting its size or passing its descriptor to another process.
    stream.flush()
    info = os.fstat(stream.fileno())
    if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= Limits().compressed:
        raise PacketError('signature_packet')
    try:
        key_fd = os.open(keyring, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        raise PacketError('signature_keyring') from None
    try:
        with os.fdopen(key_fd, 'rb') as key:
            info = os.fstat(key.fileno())
            if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= 65536:
                raise PacketError('signature_keyring')
            # gpgv trusts every key in its keyring; restrict acceptance to the
            # documented full primary fingerprint in its machine-readable result.
            with tempfile.TemporaryDirectory(prefix='mb-signature-') as home:
                sig_path = Path(home)/'packet.asc'
                sig_path.write_bytes(signature)
                stream.flush()
                stream.seek(0)
                try:
                    result = subprocess.run([
                        '/usr/bin/gpgv','--homedir',home,'--keyring',f'/proc/self/fd/{key.fileno()}',
                        '--status-fd','1',str(sig_path),f'/proc/self/fd/{stream.fileno()}'
                    ], pass_fds=(key.fileno(),stream.fileno()), capture_output=True,
                       timeout=20, env={'PATH':'/usr/bin:/bin','LANG':'C'})
                except subprocess.TimeoutExpired:
                    raise PacketError('signature_timeout') from None
                except OSError:
                    raise PacketError('signature_unavailable') from None
                if result.returncode != 0 or len(result.stdout) > 65536:
                    raise PacketError('signature_invalid')
                signer = verified_status(result.stdout.decode('ascii',errors='replace'),fingerprint)
                return {'signer':signer,'signatureSha256':hashlib.sha256(signature).hexdigest()}
    finally:
        stream.seek(0)
