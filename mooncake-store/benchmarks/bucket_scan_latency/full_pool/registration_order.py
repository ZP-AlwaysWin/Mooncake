import json, os, sys, time, hashlib
from mooncake.store import MooncakeDistributedStore, ReplicateConfig

s = MooncakeDistributedStore()
assert (
    s.setup(
        os.environ["BENCH_CLIENT_IP"] + ":45725",
        "P2PHANDSHAKE",
        0,
        64 << 20,
        "rdma",
        os.environ["BENCH_DEVICE"],
        os.environ["BENCH_MASTER"],
    )
    == 0
)
mode, label = sys.argv[1:]
keys = [label + "/order/" + str(i) for i in range(12)]


def val(k, g):
    return hashlib.sha256((k + str(g)).encode()).digest() * 8192


def put(k, g, host):
    conf = ReplicateConfig()
    conf.replica_num = 1
    conf.preferred_segment = os.environ[
        "BENCH_OLD_SEGMENT" if host == "old" else "BENCH_NEW_SEGMENT"
    ]
    assert s.put(k, val(k, g), conf) == 0
    assert s.get(k) == val(k, g)


def wait_disk():
    for _ in range(90):
        if all(
            any(x.is_local_disk_replica() for x in s.get_replica_desc(k)) for k in keys
        ):
            return
        time.sleep(0.5)
    raise RuntimeError("SSD not observed")


try:
    if mode == "seed":
        for k in keys:
            put(k, 1, "old")
        wait_disk()
        time.sleep(1)
        for k in keys:
            assert s.remove(k, force=True) == 0 and not s.get(k)
        for k in keys:
            put(k, 2, "new")
        wait_disk()
        time.sleep(2)
    else:
        states = []
        for k in keys:
            v = s.get(k)
            states.append(
                "missing"
                if not v
                else (
                    "v2"
                    if v == val(k, 2)
                    else "v1" if v == val(k, 1) else "wrong_bytes"
                )
            )
        open("/out/" + label + "-" + mode + ".json", "w").write(json.dumps(states))
finally:
    s.close()
