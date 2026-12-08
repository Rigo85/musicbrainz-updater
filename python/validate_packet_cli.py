"""No secrets/SQL/network. JSON manifest or sanitized failure."""
import json
import os
import sys
from packet_validation import validate_packet, PacketError

if __name__=='__main__':
    try:
        if len(sys.argv)!=4:
            raise ValueError('arguments')
        fd=os.open(sys.argv[1],os.O_RDONLY|os.O_NOFOLLOW)
        with os.fdopen(fd,'rb') as source:
            result=validate_packet(source,int(sys.argv[2]),expected_sequence=int(sys.argv[3]))
        print(json.dumps(result))
    except PacketError as error:
        print(json.dumps({'error':str(error)}))
        sys.exit(1)
    except Exception:
        print(json.dumps({'error':'invalid_packet'}))
        sys.exit(1)
