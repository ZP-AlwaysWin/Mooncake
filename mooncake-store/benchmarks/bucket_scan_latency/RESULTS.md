# SSD batch reads during physical-usage scans

Tested from upstream revision `9e38c3e24d542ce130dfb5d9b0652fb39c93e931`. The change adapts [upstream PR #5547](https://github.com/kvcache-ai/Mooncake/pull/5547), selecting one disk per probe and checking for incomplete or invalidated scans before reserving space. The cache lifetime default stays at 500 ms.

Each row pools two 120-second runs with seeds 41 and 42. The measured interval is the C++ Store backend call around `BatchLoad`, including index lock acquisition and SSD I/O. The scheduled column additionally includes queueing on a benchmark reader lane. Read payload is 13 × 44 KiB per batch in both profiles. The 350-batch/s profile writes 24 × 64 × 44 KiB per second. The 750-batch/s profile writes 2 × 384 × 88 KiB per second. Both offer 66 MiB/s of writes. Compare configurations within the same profile.

Hardware and fixture: one Micron 7450 NVMe SSD, ext4, bucket backend, io_uring direct reads, 96,000 extra directory entries, 12 paced reader lanes, container limit of 16 CPU cores and 12 GiB. All buckets, limits and files are local to the fixture. The 5-second medium-load pair was rerun to exclude overlap with exploratory test setup.

| Offered batches/s | Build and scan cache | Achieved batches/s | Mean ms | P95 ms | P99 ms | P99.9 ms | Max ms | Scheduled P99 ms | >100 ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 350 | Original, default (500 ms) | 349.86 | 14.256 | 162.601 | 196.141 | 213.095 | 228.907 | 196.243 | 6.557% |
| 350 | Original, 5,000 ms | 349.73 | 4.131 | 3.036 | 4.275 | 231.053 | 245.293 | 181.592 | 0.671% |
| 350 | Original, 50,000 ms | 350.00 | 2.821 | 2.924 | 3.167 | 4.121 | 219.591 | 3.257 | 0.057% |
| 350 | Patched, default (500 ms) | 350.00 | 2.708 | 2.907 | 3.290 | 3.730 | 6.927 | 3.351 | 0.000% |
| 350 | Patched, 50,000 ms | 350.00 | 2.692 | 2.902 | 3.133 | 3.354 | 5.549 | 3.194 | 0.000% |
| 750 | Original, default (500 ms) | 749.99 | 6.674 | 5.528 | 190.980 | 211.674 | 226.462 | 194.927 | 2.067% |
| 750 | Original, 5,000 ms | 749.99 | 3.407 | 2.974 | 6.267 | 226.651 | 247.809 | 183.425 | 0.293% |
| 750 | Original, 50,000 ms | 749.99 | 2.814 | 2.890 | 5.510 | 7.459 | 234.402 | 6.221 | 0.027% |
| 750 | Patched, default (500 ms) | 749.99 | 2.762 | 2.890 | 5.402 | 7.194 | 10.074 | 5.460 | 0.000% |

All 1,140,000 measured batches passed verification of all 13 returned values. All 30,720 write batches completed and returned the expected bytes for the sampled new object. The full storage backend suite passed 166 tests. An isolated SDK/Master/Store loopback TCP check on each image verified eight initial RAM reads, 95 SSD-only reads with 95 offload read RPCs, and a delete/reinsert/read of the new value after lease expiry.

A separate controlled test paused a directory stat. The original read did not finish during a 500 ms hold. The patched read completed while the writer was still paused. Both returned the expected old value and the newly written object once the writer resumed. A separate regression test injected a directory stat error, checked that no existing bucket was evicted, then repaired the fixture and retried successfully.

50,000 ms reduces scan frequency, but the original implementation still pauses readers during an actual walk. Moving the walk outside the shared index lock eliminated reads above 100 ms in the measured patched rounds. These timings characterize the Store backend in this workload. SGLang TTFT, RDMA, production queueing, and disk-saturated eviction throughput were not benchmarked here. Under repeated sample invalidation the write can return a retryable failure after four attempts; a directory scan error refuses the new write and preserves live buckets.

See [latency-results.json](latency-results.json) for individual runs, pooled service and scheduled distributions, achieved rates, validation counts, and device counters. Block statistics are sampled for the whole NVMe device, excluding a short setup and shutdown margin.
