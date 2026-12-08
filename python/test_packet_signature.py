import hashlib
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from packet_signature import verify_signature, verified_status, FINGERPRINT
from packet_validation import PacketError


class SignatureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory(prefix='mb-gpg-test-')
        cls.home=Path(cls.tmp.name);cls.packet=cls.home/'packet'
        cls.packet.write_bytes(b'Test replication packet bytes\n')
        def gpg(*args):
            return subprocess.run(['/usr/bin/gpg','--homedir',str(cls.home),'--batch',*args],
                capture_output=True,check=True,timeout=30).stdout
        cls.gpg=staticmethod(gpg)
        gpg('--pinentry-mode','loopback','--passphrase','','--quick-generate-key',
            'Updater test <fixture@example.invalid>','rsa2048','sign','0')
        cls.fpr=next(x.split(':')[9] for x in gpg('--with-colons','--list-keys').decode().splitlines() if x.startswith('fpr:'))
        cls.key=cls.home/'keyring.gpg';cls.key.write_bytes(gpg('--export',cls.fpr))
        gpg('--output',str(cls.home/'packet.asc'),'--detach-sign',str(cls.packet))
        cls.signature=(cls.home/'packet.asc').read_bytes()

    @classmethod
    def tearDownClass(cls):
        subprocess.run(['/usr/bin/gpgconf','--homedir',str(cls.home),'--kill','all'],capture_output=True,timeout=10)
        cls.tmp.cleanup()

    def verify(self,signature=None,fingerprint=None):
        with self.packet.open('rb') as stream:
            result=verify_signature(stream,self.signature if signature is None else signature,
                                    keyring=self.key,fingerprint=self.fpr if fingerprint is None else fingerprint)
            self.assertEqual(stream.tell(),0)
            return result

    def test_real_crypto_accepts_and_records_hash(self):
        result=self.verify();self.assertEqual(result['signer'],self.fpr)
        self.assertEqual(result['signatureSha256'],hashlib.sha256(self.signature).hexdigest())

    def test_frozen_buffered_copy_is_flushed_before_verification(self):
        with tempfile.TemporaryFile() as frozen:
            frozen.write(self.packet.read_bytes())
            self.assertEqual(verify_signature(frozen,self.signature,keyring=self.key,fingerprint=self.fpr)['signer'],self.fpr)

    def test_wrong_trust_anchor_rejected(self):
        with self.assertRaisesRegex(PacketError,'signature_invalid'):self.verify(fingerprint=FINGERPRINT)

    def test_changed_bytes_rejected(self):
        original=self.packet.read_bytes()
        try:
            self.packet.write_bytes(b'altered packet\n')
            with self.assertRaisesRegex(PacketError,'signature_invalid'):self.verify()
        finally:self.packet.write_bytes(original)

    def test_missing_truncated_or_extra_signature_rejected(self):
        for signature in (b'',self.signature[:20],b'<html>challenge</html>',self.signature*2,b'x'*65537):
            with self.subTest(size=len(signature)), self.assertRaises(PacketError):self.verify(signature)

    def test_missing_keyring_rejected(self):
        with self.packet.open('rb') as stream,self.assertRaisesRegex(PacketError,'signature_keyring'):
            verify_signature(stream,self.signature,keyring=self.home/'missing')

    def test_native_timeout_and_absent_tool_sanitized(self):
        for error,code in [(subprocess.TimeoutExpired('private',20),'signature_timeout'),(FileNotFoundError('private'),'signature_unavailable')]:
            with patch('packet_signature.subprocess.run',side_effect=error),self.assertRaisesRegex(PacketError,code):self.verify()

    def test_expired_revoked_weak_and_ambiguous_status_rejected(self):
        valid=f'[GNUPG:] VALIDSIG {FINGERPRINT} 2026-12-07 1796600000 0 4 0 1 10 00 {FINGERPRINT}'
        self.assertEqual(verified_status(valid),FINGERPRINT)
        for text in [valid+'\n[GNUPG:] '+code for code in ['EXPKEYSIG','EXPSIG','REVKEYSIG','BADSIG','NO_PUBKEY','FAILURE']]+[valid+'\n'+valid,valid.replace('1 10 00','1 2 00'),valid.replace('10 00','10 01')]:
            with self.subTest(text=text),self.assertRaisesRegex(PacketError,'signature_invalid'):verified_status(text)
