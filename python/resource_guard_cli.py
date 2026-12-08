"""One private stdin policy, bounded JSON lines; used only by the Node supervisor."""
import json
import signal
import sys
import threading
from resource_guard import probe, checked_policy, CODES
from packet_validation import PacketError

stop = threading.Event()
signal.signal(signal.SIGTERM, lambda *_: stop.set())
signal.signal(signal.SIGINT, lambda *_: stop.set())
try:
    raw = sys.stdin.buffer.read(16385)
    if len(raw) > 16384:
        raise PacketError('guard_configuration')
    policy = checked_policy(json.loads(raw))
    while not stop.is_set():
        print(json.dumps({'ok': True, 'snapshot': probe(policy)}), flush=True)
        stop.wait(policy['intervalMs']/1000)
except BaseException as error:
    code = str(error) if isinstance(error, PacketError) and str(error) in CODES else 'guard_configuration'
    print(json.dumps({'ok': False, 'code': code}), flush=True)
    sys.exit(1)
