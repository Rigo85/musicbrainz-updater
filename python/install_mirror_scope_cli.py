"""Explicit target-bound installation of an already reviewed private scope manifest."""
import argparse
import json
import os
import stat
import sys
from apply_cli import read_connection
from applicator import connect_lab
from mirror_scope import install_scope_policy, CODES
from packet_validation import PacketError

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--database-file',required=True)
    parser.add_argument('--manifest-file',required=True)
    parser.add_argument('--apply',required=True,action='store_true')
    args=parser.parse_args()
    db=None
    try:
        dsn=read_connection(args.database_file)
        fd=os.open(args.manifest_file,os.O_RDONLY|os.O_NOFOLLOW)
        with os.fdopen(fd) as f:
            info=os.fstat(f.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.getuid() or info.st_mode&0o077 or info.st_size>131072:
                raise PacketError('invalid_private_file')
            manifest=json.load(f)
        db=connect_lab(dsn)
        result=install_scope_policy(db,manifest)
        db.commit()
        print(json.dumps({'result':result}))
        return 0
    except Exception as error:
        if db:db.rollback()
        safe=CODES|{'lab_target_required','lab_server_required','writer_busy','invalid_private_file'}
        code=str(error) if isinstance(error,PacketError) and str(error) in safe else 'scope_install_failed'
        print(json.dumps({'error':code}))
        return 1
    finally:
        if db:db.close()

if __name__=='__main__':sys.exit(main())
