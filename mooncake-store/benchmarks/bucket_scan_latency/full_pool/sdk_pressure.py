import os
import collections, concurrent.futures as cf, hashlib, json, random, sys, threading, time
from pathlib import Path
from mooncake.store import MooncakeDistributedStore

label = sys.argv[1]
s = MooncakeDistributedStore()
assert (
    s.setup(
        os.environ["BENCH_CLIENT_IP"] + ":45723",
        "P2PHANDSHAKE",
        0,
        64 << 20,
        "rdma",
        os.environ["BENCH_DEVICE"],
        os.environ["BENCH_MASTER"],
    )
    == 0
)


def key(i):
    return f"full/{label}/{i}"


def data(i):
    return hashlib.sha256(key(i).encode()).digest() * 8192


def desc(i):
    return [
        (r.is_memory_replica(), r.is_local_disk_replica())
        for r in s.get_replica_desc(key(i))
    ]


published = []
counter = collections.Counter()
lock = threading.Lock()
stopping = threading.Event()


def count(k, n=1):
    with lock:
        counter[k] += n


def writer(w):
    i = w
    while not stopping.is_set():
        v = data(i)
        rc = s.put(key(i), v)
        if not rc:
            with lock:
                published.append(i)
                counter["put_ok"] += 1
        else:
            count("put_rc_" + str(rc))
            time.sleep(0.005)
        i += 4


def reader(lane):
    rng = random.Random(901 + lane)
    while not stopping.is_set():
        with lock:
            i = rng.choice(published) if published else None
        if i is None:
            time.sleep(0.01)
            continue
        v = s.get(key(i))
        if v:
            count("read_ok" if v == data(i) else "byte_mismatch")
        else:
            count("empty_read")


def check(expect):
    if not expect:
        raise AssertionError("verification failed")


try:
    start = time.monotonic()
    with cf.ThreadPoolExecutor(max_workers=10) as pool:
        jobs = [pool.submit(writer, i) for i in range(4)] + [
            pool.submit(reader, i) for i in range(6)
        ]
        try:
            for tick in range(25):
                time.sleep(2)
                print(json.dumps(dict(tick=tick, **counter)), flush=True)
                for f in jobs:
                    if f.done():
                        f.result()
        finally:
            stopping.set()
        for f in jobs:
            f.result()
    time.sleep(3)
    # Reopen an independent client for the final disk-only and eviction checks.
    s.close()
    s = MooncakeDistributedStore()
    check(
        s.setup(
            os.environ["BENCH_CLIENT_IP"] + ":45724",
            "P2PHANDSHAKE",
            0,
            64 << 20,
            "rdma",
            os.environ["BENCH_DEVICE"],
            os.environ["BENCH_MASTER"],
        )
        == 0
    )
    before = s.get_offload_rpc_read_count()
    for i in random.Random(953).sample(published, min(1500, len(published))):
        replicas = desc(i)
        if any(d for _, d in replicas) and not any(m for m, _ in replicas):
            v = s.get(key(i))
            count("final_ssd_ok" if v == data(i) else "final_ssd_bad")
        elif any(m for m, _ in replicas):
            v = s.get(key(i))
            count("final_ram_ok" if v == data(i) else "final_ram_bad")
        else:
            v = s.get(key(i))
            count("final_absent_ok" if not v else "final_absent_bad")
    counter["ssd_rpc_delta"] = s.get_offload_rpc_read_count() - before
    # Same key is removed, checked absent, and reinserted with an unrelated value.
    i = published[-1]
    s.put(key(i), data(i))
    time.sleep(0.4)
    rc = s.remove(key(i), force=True)
    count("remove_ok" if rc == 0 else "remove_bad")
    count("remove_absent_ok" if not s.get(key(i)) else "remove_absent_bad")
    rc = s.put(key(i), data(-1))
    count("replace_ok" if rc == 0 and s.get(key(i)) == data(-1) else "replace_bad")
    result = {**counter, "elapsed_s": time.monotonic() - start}
    Path("/out/" + label + "-sdk.json").write_text(json.dumps(result))
    check(
        counter["put_ok"] * 262144 > 3 * (1 << 30)
        and counter["final_ssd_ok"]
        and counter["ssd_rpc_delta"]
        and counter["final_absent_ok"]
        and not any(
            v for k, v in counter.items() if k.endswith("_bad") or k == "byte_mismatch"
        )
    )
finally:
    s.close()
