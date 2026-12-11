# Full-pool SSD read, write and eviction tests

The subject is the storage-backend physical-usage scan at upstream revision `9e38c3e24d542ce130dfb5d9b0652fb39c93e931`. The four cells combine the original or patched library with 500 or 5000 ms scan-cache TTL. These measurements were made on disposable pools. The backend benchmark and the multi-node SDK check answer different questions.

## Running the backend benchmark

Build the small test library with the include paths and ABI flags of a configured Mooncake build. Run it with the Mooncake Python extension from the image under test. The parent benchmark's fixture command creates 96,000 empty files. Share the fixture read-only across runs and use a new, writable SSD directory for each run.

```sh
python3 pressure.py build "$MOONCAKE_BUILD" "$PWD/full.so"
python3 ../bench.py fixture "$FIXTURE_PARENT/probe_tree"
mkdir -p "$NEW_SSD_DIRECTORY" "$RESULT_DIRECTORY"
docker run --rm --network none --security-opt seccomp=unconfined \
  --ulimit memlock=-1 --cpus=16 --memory=12g \
  -v "$PWD:/bench:ro" -v "$RESULT_DIRECTORY:/out" \
  -v "$NEW_SSD_DIRECTORY:/ssd" -v "$FIXTURE_PARENT/probe_tree:/ssd/probe_tree:ro" \
  -e MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/ssd \
  -e MOONCAKE_OFFLOAD_USE_URING=true \
  -e MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE=268435456 \
  -e MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES=285212672 \
  -e MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=lru \
  -e MOONCAKE_OFFLOAD_BUCKET_DISK_SCAN_CACHE_MS="$SCAN_MS" \
  --entrypoint python3 "$IMAGE" /bench/pressure.py run /bench/full.so /out/run \
  --seconds-per-stage 12 --seed 711
```

Set ownership of the output and writable SSD directory to the container UID. Use seeds 711, 712, 713 for the single-bucket workload, and 982, 983 with `--scatter --seconds-per-stage 7` for the multi-bucket workload. Each run first proves that the LRU callback retired at least 192 keys. Then one unpaced writer issues 64 objects per batch, concurrently with 4, 16, 48, 96 and 192 closed-loop reader lanes in succession. Each batch reads thirteen 44 KiB values. The contiguous case draws from one live bucket. The scatter case chooses a random live bucket for each key. Some selections can straddle an eviction. The backend and its aligned read buffers run inside the process. These are backend service times. The timer excludes key selection, byte verification and scheduling delay. Application TTFT, network latency and arrival-queueing latency are outside this measurement.

Every returned value is compared byte-for-byte to a payload derived from the complete key ID and block offset. Eviction-race misses are counted separately when a batch contained a key retired by the end of the same phase. At quiescence the test checks metadata presence for every successfully published key, reads **every** remaining value, and probes 128 retired keys per run through the read API. Success-only service quantiles are pooled from raw samples. Successful batches/s uses measured wall time, including verification, draining and contention. For each phase the reader and writer rows share the same retired-key count.

## Three-node SDK and restart checks

Run the SDK client on a fourth machine. Use one RDMA Store per backend host with `mlx5` devices chosen for those hosts, three distinct SSD directories, 512 MiB RAM and 1 GiB logical bucket quota per Store, 1152 MiB physical quota, bucket LRU, aligned direct writes, io_uring, one-second heartbeat, flush-partial-buckets enabled. The controlled second series also advertises 1 GiB per Store to the Master. In the first exploratory series the advertised ceiling was 8 GiB per Store while each bucket backend enforced 1 GiB. Master flags are `--enable_offload=true --default_kv_lease_ttl=250ms --eviction_high_watermark_ratio=0.72 --eviction_ratio=0.15 --promotion_on_hit=false`. Start with empty test directories. The runtime selected non-fixed io_uring for the SDK Stores. Set `BENCH_CLIENT_IP`, `BENCH_MASTER` (host:RPC port) and `BENCH_DEVICE` in the client container. Mount a writable `/out`.

```sh
python3 sdk_pressure.py "$RUN_NAME"
python3 restart_check.py before "$RUN_NAME"
# Stop all three Stores, keep the Master, wait for its mounted RAM capacity to reach zero.
# Start the same Stores on the original directories. Wait for all to finish initialization.
python3 restart_check.py after "$RUN_NAME"
```

The SDK uses 4 put threads and 6 get threads for 50 seconds. Each 256 KiB payload derives from its key. All nonempty responses are checked. Concurrent empty reads are reported separately; a concurrent empty read alone does not establish why it missed. A fresh client subsequently checks 1,500 sampled keys against replica state, including genuine SSD-only hits verified by the offload RPC counter. Saturation can cause SDK put error -200. A successful write acknowledgment does not guarantee indefinite cache retention.

The restart check records 118 SSD-only controls, one confirmed delete, and one same-key replacement. It checks the replacement before restart and requires a reported disk replica. A nonzero exit after restart is an intentional indication that at least one correctness invariant failed.

For the ordering experiment set `BENCH_OLD_SEGMENT` and `BENCH_NEW_SEGMENT` to two different Store RAM segment names. With both Stores online, run `python3 registration_order.py seed "$RUN_NAME"`. Each of 12 keys is written to the first Store, verified, observed on SSD, deleted, then rewritten with a new value on the second Store and verified again. Stop the Stores, wait for Master RAM capacity zero, start just the old-value Store and run `python3 registration_order.py read-old-first "$RUN_NAME"`. Add the new-value Store and run again with a new output label. Repeat with reversed startup order, retaining the same SSD files and Master. A valid ordering experiment requires checking that both physical payload generations were present or that the expected values were independently witnessed on both sides.

See [measured results](RESULTS.md) and [the per-run CSVs](results/).
