BEGIN;
ALTER TABLE musicbrainz_updater.packages
 ADD COLUMN signature bytea,
 ADD COLUMN signature_sha256 text,
 ADD COLUMN signer text,
 ADD CONSTRAINT packet_signature_complete CHECK (
   (signature IS NULL AND signature_sha256 IS NULL AND signer IS NULL) OR
   (signature IS NOT NULL AND octet_length(signature) BETWEEN 1 AND 65536
    AND signature_sha256 IS NOT NULL AND signature_sha256 ~ '^[a-f0-9]{64}$'
    AND signer IS NOT NULL AND signer = 'D5E63B4BDCCE195642948684B8FC2375C777580F'));
ALTER TABLE musicbrainz_updater.packet_receipts
 ADD COLUMN signature_sha256 text,
 ADD COLUMN signer text,
 ADD CONSTRAINT receipt_signature_complete CHECK (
   (signature_sha256 IS NULL AND signer IS NULL) OR
   (signature_sha256 IS NOT NULL AND signature_sha256 ~ '^[a-f0-9]{64}$'
    AND signer IS NOT NULL AND signer = 'D5E63B4BDCCE195642948684B8FC2375C777580F'));
COMMIT;
