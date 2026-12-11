import os
import sys, hashlib, json, time, random
from pathlib import Path
from mooncake.store import MooncakeDistributedStore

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
label = sys.argv[2]
p = Path("/out/" + label + "-witnesses.json")


def payload(k):
    return hashlib.sha256(k.encode()).digest() * 8192


def disk(k):
    r = s.get_replica_desc(k)
    return any(v.is_local_disk_replica() for v in r) and not any(
        v.is_memory_replica() for v in r
    )


try:
    if sys.argv[1] == "before":
        witnesses = []
        rng = random.Random(821)
        for i in rng.sample(range(275000), 30000):
            k = f"full/{label}/{i}"
            if disk(k) and s.get(k) == payload(k):
                witnesses.append(k)
            if len(witnesses) >= 120:
                break
        assert len(witnesses) >= 50, len(witnesses)
        # Keep an explicit tombstone and replace one earlier SSD-only value.
        rem, rep = witnesses.pop(), witnesses.pop()
        assert s.remove(rem, force=True) == 0 and not s.get(rem)
        assert s.remove(rep, force=True) == 0 and s.put(rep, payload(rep + "/v2")) == 0
        assert s.get(rep) == payload(rep + "/v2"), "new value not immediately readable"
        # Wait for the new generation to be advertised on SSD before restarting.
        for _ in range(120):
            if any(v.is_local_disk_replica() for v in s.get_replica_desc(rep)):
                break
            time.sleep(0.25)
        else:
            raise RuntimeError("replacement still lacks disk replica")
        p.write_text(json.dumps(dict(keys=witnesses, removed=rem, replaced=rep)))
    else:
        w = json.loads(p.read_text())
        a = time.monotonic()
        attempts = 0
        while time.monotonic() - a < 90:
            attempts += 1
            if all(disk(k) for k in w["keys"][:5]):
                break
            time.sleep(1)
        before = s.get_offload_rpc_read_count()
        wrong = []
        missing = []
        verified = 0
        for k in w["keys"]:
            v = s.get(k)
            if v == payload(k):
                verified += 1
            elif not v:
                missing.append(k)
            else:
                wrong.append(k)
        result = dict(
            witnesses=len(w["keys"]),
            verified=verified,
            missing=missing,
            wrong=wrong,
            read_rpc_delta=s.get_offload_rpc_read_count() - before,
            removed_still_absent=not s.get(w["removed"]),
            replacement_v2=s.get(w["replaced"]) == payload(w["replaced"] + "/v2"),
            attempts=attempts,
        )
        for field in ("removed", "replaced"):
            k = w[field]
            actual = s.get(k)
            result[field + "_content"] = (
                "empty"
                if not actual
                else (
                    "v1"
                    if actual == payload(k)
                    else "v2" if actual == payload(k + "/v2") else "unexpected_bytes"
                )
            )
        Path("/out/" + label + "-restart.json").write_text(json.dumps(result))
        print(result)
        assert (
            not missing
            and not wrong
            and result["removed_still_absent"]
            and result["replacement_v2"]
        )
finally:
    s.close()
