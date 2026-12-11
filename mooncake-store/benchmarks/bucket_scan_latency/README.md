# Bucket Store SSD scan contention benchmark

This Linux fixture measures the on-host Store bucket read path while another thread offloads new objects. It exercises the `BatchLoad` and `BatchOffload` implementations exported by the installed Mooncake Python extension. It does not exercise an inference server, network transfer, Master, or Store RPC queue.

## Reproduce

Use an isolated scratch NVMe filesystem, the same Mooncake commit for the build headers and binary, and a CMake build directory produced with `-DCMAKE_EXPORT_COMPILE_COMMANDS=ON`. The Store wheel must include the bucket backend and io_uring support. Allow io_uring in the container. Build the harness in the same C++/glibc environment as the wheel. `bench.py` and `scanbench.cpp` must be in the same directory.

```bash
python3 bench.py build /path/to/Mooncake/build /tmp/scanbench.so
export MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/mnt/scratch/new-run-A
export MOONCAKE_OFFLOAD_USE_URING=true
export MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE=34359738368
export MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES=34359738368
export MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=lru
python3 bench.py fixture "$MOONCAKE_OFFLOAD_FILE_STORAGE_PATH/probe_tree"
unset MOONCAKE_OFFLOAD_BUCKET_DISK_SCAN_CACHE_MS
python3 bench.py run /tmp/scanbench.so /tmp/scan-result-A --seconds 120 --seed 41
```

Start each run with a new Store directory. To reuse the 96,000-entry fixture, bind-mount just its `probe_tree` subdirectory into each new root. Allow at least 10 GiB per run. Repeat with `MOONCAKE_OFFLOAD_BUCKET_DISK_SCAN_CACHE_MS=5000` and `50000`. Compare original and patched Store builds, interleaving them and reversing the order for seed 42.

## Workload and measurements

* Each round seeds 4,096 distinct deterministic 44 KiB values. Twelve reader lanes schedule a total of 350 batches/s. Each measured batch reads 13 distinct keys and checks all returned slices against the expected bytes.
* A concurrent writer submits 24 batches/s, 64 new keys per batch. One value from every successful batch is immediately read and verified. These extra verification reads are excluded from the reported 350 batches/s.
* CSV records contain the batch id, service time around `BatchLoad`, time from scheduled arrival through completion, and error code. The second duration includes delay behind earlier work on the same lane. The JSON records completed write batches, errors, and actual elapsed time. Use total completed measured reads divided by read wall time for achieved load.
* The physical cap is enabled with LRU. The empty-file fixture adds directory enumeration work on the SSD without requiring hundreds of GiB of payload. The measured workload stays below the cap. Eviction, rollback and recovery require separate correctness tests.
* Compute percentiles from all samples of the two equal-size rounds with nearest rank, `sorted_samples[ceil(p*n)-1]`. Per-round P99 helps distinguish an intermittent stall from a consistent change.

## Recorded results

See [RESULTS.md](RESULTS.md) and [latency-results.json](latency-results.json). For the peak profile, use a fresh Store directory and add `--read-rate 750 --large-writes` to the run command. This uses two 384-key write batches per second at 88 KiB per key. The directory cache and binary are the only differences within each load profile.
