"""For this Debian Mooncake image, share the OpenSSL 3 DSO used by CPython."""
from pathlib import Path
import ctypes
import sysconfig
import os

system_crypto = Path('/usr/lib/x86_64-linux-gnu/libcrypto.so.3')
ctypes.CDLL(str(system_crypto), mode=os.RTLD_NOW)
wheel_libs = Path(sysconfig.get_path('platlib')) / 'mooncake_transfer_engine_non_cuda.libs'
candidates = list(wheel_libs.glob('libcrypto-*.so.3'))
if len(candidates) != 1:
    raise RuntimeError(f'Expected one private OpenSSL 3 DSO, found {candidates}')
link = candidates[0].with_suffix('.new')
link.symlink_to(system_crypto)
link.replace(candidates[0])
