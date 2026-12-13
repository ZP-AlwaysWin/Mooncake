"""Run in a fresh interpreter for each order; the child must also exit zero."""
import sys
if sys.argv[1] == 'ssl-first':
    import ssl
    ssl.create_default_context()
from mooncake.store import MooncakeDistributedStore
from mooncake import engine
import hashlib
import ssl
ssl.create_default_context()
assert hashlib.sha256(b'mooncake').digest()
dsos = {row.split()[-1] for row in open('/proc/self/maps') if '/libcrypto' in row}
assert len(dsos) == 1, dsos
print(*dsos)
