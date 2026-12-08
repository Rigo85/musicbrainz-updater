"""Bounded private protocol, no network and no arbitrary trust configuration."""
import base64
import json
import os
import sys
from packet_signature import verify_signature, CODES
from packet_validation import PacketError

if __name__ == '__main__':
    try:
        value=json.loads(sys.stdin.buffer.read(100001))
        if set(value) != {'path','signature'}:
            raise PacketError('signature_invalid')
        signature=base64.b64decode(value['signature'],validate=True)
        fd=os.open(value['path'],os.O_RDONLY|os.O_NOFOLLOW)
        with os.fdopen(fd,'rb') as packet:
            result=verify_signature(packet,signature)
        print(json.dumps(result))
    except Exception as error:
        code=str(error) if isinstance(error,PacketError) and str(error) in CODES else 'signature_invalid'
        print(json.dumps({'error':code}))
        sys.exit(1)
