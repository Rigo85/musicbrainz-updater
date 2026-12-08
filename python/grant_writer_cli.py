"""Install reviewed grants on an existing restricted role, only in a lab."""
import argparse,json
from apply_cli import read_connection
from applicator import connect_lab
from packet_validation import PacketError
from writer_permissions import grant_writer,CODES
from mirror_scope import CODES as SCOPE_CODES

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--database-file',required=True)
    parser.add_argument('--role',required=True)
    parser.add_argument('--apply',action='store_true',required=True)
    args=parser.parse_args();db=None
    try:
        db=connect_lab(read_connection(args.database_file))
        with db.cursor() as c:
            c.execute('SELECT manifest FROM musicbrainz_updater.mirror_scope_policy WHERE singleton')
            row=c.fetchone()
        if row is None:raise PacketError('mirror_scope_missing')
        result=grant_writer(db,args.role,row[0]['scope']);db.commit()
        print(json.dumps({'result':'granted',**result}));return 0
    except Exception as error:
        if db:db.rollback()
        safe=CODES|SCOPE_CODES|{'lab_target_required','lab_server_required','invalid_private_file'}
        code=str(error) if isinstance(error,PacketError) and str(error) in safe else 'writer_grants_failed'
        print(json.dumps({'error':code}));return 1
    finally:
        if db:db.close()

if __name__=='__main__':raise SystemExit(main())
