# MusicBrainz replication trust anchor

Full primary fingerprint: D5E63B4BDCCE195642948684B8FC2375C777580F.
Published at https://musicbrainz.readthedocs.io/en/latest/musicbrainz_database/download.html
and https://musicbrainz.org/doc/MusicBrainz_Database/Download .
Public key retrieved from https://keyserver.ubuntu.com/pks/lookup?op=get&search=0xD5E63B4BDCCE195642948684B8FC2375C777580F
and fingerprint checked against that documentation; not learned from a packet.
Binary keyring SHA256: 6a3f7ffc111624e9735ad23c6082cefafd0b1b76732e8418bcd8a75f14d5342c.
Signature endpoint documented at https://metabrainz.org/api/ .

Runtime uses gpgv offline, an isolated temporary home, this keyring and the full
fingerprint. It accepts one binary signature with SHA-256 or stronger. No key
server, personal GPG home, imported secret key or automatic key rotation.
An upstream signing-key change requires a reviewed code/keyring update.
