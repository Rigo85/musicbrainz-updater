/** Derived tables and optional CD stubs unavailable in this mirror profile. Their
 * maintenance is disabled individually by a reviewed, fingerprinted SQL policy. */
export const excludedMirrorTables=[
 'artist_release','artist_release_nonva','artist_release_va','artist_release_pending_update',
 'artist_release_group','artist_release_group_nonva','artist_release_group_va',
 'artist_release_group_pending_update','release_first_release_date',
 'recording_first_release_date','area_containment',
 'release_raw','track_raw','cdtoc_raw'
].map(name=>'musicbrainz.'+name);
