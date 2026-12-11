# Results at the SSD eviction boundary

**The scan-lock change reduces read stalls under eviction. The restart correctness check fails.** Both the original 500 ms and patched 5000 ms builds can serve the old payload of a deleted and reinserted key after Store registration. The deterministic order experiment below reproduced this independently of load.

## Backend latency under pressure

One Micron 7450 NVMe, ext4, io_uring, a 96,000-entry directory fixture, 16 CPU quota, one continuously writing lane, 64 × 44 KiB per write and 13 × 44 KiB per read. Each run exercised 4, 16, 48, 96 and 192 unpaced reader lanes. This table uses 192, the highest concurrency tested. The patched build's same-bucket throughput changed by less than 1% from 96 to 192 lanes. Three rounds used one bucket per read and two rounds distributed the keys of each read across independently sampled buckets. Each cell pools successful batches within the same configuration and workload. Variable write rates and concurrent misses are retained in the CSVs.

| Build | Scan TTL | One bucket P95 / P99 ms | Successful batches/s | Scattered P95 / P99 ms | Successful batches/s |
|---|---:|---:|---:|---:|---:|
| Original | 500 ms | 172.35 / 193.02 | 2,276 | 160.91 / 196.29 | 1,317 |
| Original | 5000 ms | 217.27 / 238.50 | 2,102 | 187.37 / 209.27 | 1,215 |
| Patched | 500 ms | 51.22 / 82.79 | 9,378 | 25.08 / 28.19 | 9,403 |
| Patched | 5000 ms | 47.45 / 76.43 | 9,387 | 24.82 / 27.77 | 9,444 |

At 5000 ms same-bucket throughput on the patched build was 4.47 times the original and P99 fell by 68%. Its same-bucket P99 varied from 74.26 to 77.67 ms across three rounds. Original 5000 ms varied from 172.28 to 253.53 ms. These data do not establish that increasing the original TTL intrinsically slows reads. Bucket finalization invalidates the physical-usage sample; sustained eviction can therefore require a fresh scan before the TTL expires. Moving the scan outside the index write lock allows readers to proceed. Writes still do scanning and eviction work. Single-bucket write P99 for original 500, original 5000, patched 500 and patched 5000 was 232.60, 252.57, 258.33 and 224.64 ms respectively.

The twenty runs performed 56,313,920 successful object-level read comparisons in the timed workloads. A total of 527,552 object writes succeeded including prefilling, 408,512 objects were evicted, and all 119,040 remaining values passed the quiescent check. There were 10,421 failed read batches compatible with a member being evicted in that phase, zero unclassified read errors, zero byte mismatches, zero write errors at this API and zero final index discrepancies. The tests also made 2,560 negative probes for known retired keys.

## SDK and restart correctness

Three RDMA Stores and a separate client exercised physical NVMe bucket storage. Two SDK runs per configuration made 1,599,769 successful puts, verified every nonempty concurrent read (1,746,284), and confirmed 246 SSD-only reads via a fresh client and the SSD RPC counter. The eight cycles also returned **174,523 put failures with code -200** (capacity pressure). Individual empty read responses under concurrent eviction were not attributed. The isolated Store quota was 1 GiB per backend. The larger existing deployment and its data were kept separate.

In the controlled restart series the Master stayed up and its mounted RAM capacity was observed at zero before the three Stores restarted from their existing directories. All 118 untouched SSD-only objects per configuration survived, with a matching SSD read RPC for each. **In all four configurations a previously deleted key returned v1.** For one reinserted key per configuration, original 500, original 5000 and patched 500 returned v2 in this series, while patched 5000 returned v1. The exact v1 and v2 payloads were found in bucket files. The first exploratory series sometimes also observed 118 controls still missing at its 90 s observation cutoff when old-client retirement was not awaited. See the per-run records for this distinct recovery timeline.

### Controlled registration order

Twelve unique keys each received v1 in one Store and v2 after a confirmed remove in a different Store. Byte-level inspection found all twelve v1 values on the old-value Store, and all twelve v2 values on the new-value Store. The Master stayed up. After both processes stopped and their registered RAM capacity fell to zero, their Store registration order was reversed on successive attempts.

| Build | Old Store registers first, after both are up | New Store registers first, after both are up |
|---|---|---|
| Original, 500 ms | 12/12 v1 (stale) | 12/12 v2 |
| Patched, 5000 ms | 12/12 v1 (stale) | 12/12 v2 |

Startup scans existing bucket metadata and reannounces the objects. An already acknowledged delete or replacement at the Master did not reliably suppress those historical on-disk records in this test. Changing scan TTL does not provide persistent ordering between key generations. The scan optimization should not be treated as a fix for mutable-key restart semantics. Reliable reuse of a logical key would require an authoritative durable deletion/version check across Store registrations, or a new immutable versioned key and an independently maintained mapping to the current generation.
