# Blind delta writes against read-modify-write

## Question

A mutation that is associative, such as adding to a counter or adding an id
to a posting list, can be written as a delta without reading the current
value. Reads and compaction fold the deltas onto the base. Should BasisDB
write such mutations blind?

We expected a gain only when the read in a read-modify-write costs I/O, which
means the data is larger than memory. Azure DocumentDB reports that case under
a 4 MB memory budget: at the largest index its figure 16 plots, about 9.5 GB,
blind updates issue roughly 12 times fewer I/Os than read-modify-write (Shukla
et al., "Schema-Agnostic Indexing with Azure DocumentDB", VLDB 2015, section
5.5, https://www.vldb.org/pvldb/vol8/p1668-shukla.pdf). This experiment
measures the effect on our hardware, with the data in memory and at ten times
the memory cap.

## Answer

Yes, for data larger than memory and for long values. A small value that is
already in memory gains little or nothing.

The experiment drives RocksDB, not BasisDB. It shows what the technique is
worth to a disk-backed LSM tree. It does not show how fast BasisDB is, or how
much faster it would become.

| Case | Blind ops/s over read-modify-write |
|---|---|
| Posting lists in memory, batched or without a log | 25.9x, 13.2x |
| Posting lists at 10x memory, batched or without a log | 19.0x, 12.0x |
| Uniform counters at 10x memory, batched or without a log | 12.6x, 13.5x |
| Zipf counters at 10x memory, batched or without a log | 6.1x, 6.5x |
| Counters in memory, batched or without a log | 0.9x to 1.5x |
| Any workload with a sync on every write | 1.1x to 2.1x |

[Results](#results) has every cell, and
[What BasisDB should do next](#what-basisdb-should-do-next) has the
recommendation.

## Method

The test vehicle is RocksDB, a disk-backed LSM tree, driven from Rust through
the `rocksdb` crate. This is a measurement, not BasisDB code. Each workload
runs in two modes:

- **rmw:** `get`, then `put`, with nothing else between them.
- **blind:** `merge` with an associative merge operator. A full merge folds
  the operands onto the base. A partial merge folds a run of operands into
  one operand, which is valid because the operators are associative.

Four writer threads share the database. Writer `i` owns the keys congruent to
`i` modulo 4, so no two writers touch a key and the read-modify-write needs no
lock. Both modes run the same writers on the same keys.

### Workloads

- **Counters:** an 8-byte little-endian counter per key. Each operation adds a
  random 64-bit amount, wrapping. Keys are chosen uniformly, or by Zipf with
  exponent 0.99.
- **Postings:** each key is a term whose value is a sorted list of 8-byte
  document ids. Each operation adds one new document id to a term chosen by
  Zipf with exponent 0.99. New ids increase, as an indexer's do, so an id
  lands at the end of its list. In blind mode an operand is a list of one id
  and the merge is a sorted set union. In rmw mode the writer reads the list,
  inserts the id and writes the list back.

Zipf ranks are scattered over each writer's keys by multiplying by a prime
modulo the key count, so hot keys do not share blocks.

### Sizes

The load writes every key with its base value: counters start at zero, and
each term starts with 64 random ids, a 512-byte list. Compression is off, so
bytes on disk are bytes in memory.

| Size | Counters | Terms | Live SST bytes | Memory cap |
|---|---|---|---|---|
| fits | 96,000,000 | 4,000,000 | about 2.1 GB each | none, and the database is read into the page cache before the warmup |
| 10x | 960,000,000 | 40,000,000 | about 21 GB each | 2 GiB, page cache included |

The cap is a cgroup limit: `sudo systemd-run --scope -p MemoryMax=2G`. The
block cache is 512 MiB in every run. Index and filter blocks live in the block
cache, so the cap bounds them too. The bottom level has no Bloom filter,
because every read looks up a key that exists.

The load writes sorted SST files and ingests them, so every run starts from
the same fully compacted database. Each run starts from a checkpoint of it,
which hard-links the SST files, so no run sees another's writes.

### Durability

Every cell runs three ways, which separates the read cost from the sync cost:

- **sync:** each operation is its own write with `sync = true`.
- **batch:** 100 operations share one synced write, as group commit does.
  A read-modify-write of a key already changed in the pending batch reads the
  pending value.
- **no-wal:** the write-ahead log is off.

### Measurement

Before each run the script takes the lock that benchmarks sharing a host
hold through their measured runs, then syncs and drops the page cache. Each run warms
up for 30 seconds and measures for 120. Within the window it records:

- operations per second
- p50 and p99 latency, from the start of an operation to the end of the write
  that commits it, so a batched operation waits for its batch
- read and write IOPS and MB/s of the NVMe device, from `/proc/diskstats`
- the process's CPU time as a percentage of one core

After the correctness check below, it records RocksDB's cumulative compaction
line, so those totals include work that continued past the window.

Every cell runs 3 times. The tables give the median with the lowest and
highest run in parentheses. The rmw and blind runs of a cell run back to
back, and the rounds interleave, so drift on the host falls on both modes.

### Correctness check

One key in 64, chosen by hash, is in a model. Each writer records every
argument it applies to a sampled key, in order. After the window the run reads
every sampled key it touched and compares the value with one computed from
the base value and the arguments, without the merge operator or the rmw step.
A run with any mismatch exits with an error, and the summary refuses to print
when any run failed. The tables give the number of keys checked in the run
with the median throughput.

## Host

- **Instance:** AWS EC2 i4i.2xlarge in us-east-1, dedicated to this
  experiment: 8 vCPUs of an Intel Xeon Platinum 8375C at 2.90 GHz (4 cores, 2
  threads each), 61 GiB of memory.
- **Disk:** the instance's local 1.7 TiB NVMe SSD, ext4 with `noatime`.
- **OS:** Ubuntu 24.04.5, kernel 7.0.0-1018-aws.
- **Date:** 2026-11-30.
- **Build:** Rust 1.100, release profile, on Ubuntu 24.04 with glibc 2.39.
- **Crates:** `rocksdb` 0.25.0 with RocksDB 11.8.1 (`librocksdb-sys`
  0.19.0+11.8.1), `rand` 0.10.4, `rand_distr` 0.6.0, `hdrhistogram` 7.6.0,
  `nix` 0.32.0, `clap` 4.6.10, `serde` 1.0.229, `serde_json` 1.0.154 and
  `anyhow` 1.0.105.
- **Harness:** the runs used the Rust in commit
  [`9bb868119020fe2c258191b34b0dd64c720887fc`](https://github.com/dedalus-labs/basisdb/commit/9bb868119020fe2c258191b34b0dd64c720887fc).
  It has been restructured since and not measured again.

Nothing else ran on the instance, so the runs pointed `BLIND_LOCK` at a lock
file of their own.

## Commands

```bash
cargo build --release
```

```bash
export BLIND_LOCK=/data/blind/bench.lock
```

```bash
./run.sh target/release/blind-deltas /data/blind/work nvme1n1 /data/blind/results.jsonl
```

`run.sh` loads both datasets at one size, runs every cell, removes the data,
and moves to the next size. At the end it prints the summary tables with
`blind-deltas summarize`.

Print the tables below again from the recorded runs:

```bash
cargo run --release --locked -- summarize results.jsonl
```

`cargo test --locked` checks that this README still holds those tables, and runs
every mode and durability on a small database.

## Results

All 108 runs finished, three per cell, and no checked key differed from the
model. [`results.jsonl`](results.jsonl) has one line per run, including the
compaction totals that the tables leave out.

| Workload and durability | rmw ops/s | blind ops/s | blind / rmw | rmw read IOPS | blind read IOPS |
|---|---|---|---|---|---|
| Counters-Uniform fits Sync | 15,993 | 20,556 | 1.3x | 0.0 | 0.1 |
| Counters-Uniform fits Batch | 242,026 | 363,882 | 1.5x | 0.0 | 0.0 |
| Counters-Uniform fits NoWal | 277,928 | 384,989 | 1.4x | 0.0 | 0.0 |
| Counters-Zipf fits Sync | 17,899 | 20,457 | 1.1x | 0.0 | 0.1 |
| Counters-Zipf fits Batch | 421,194 | 413,882 | 1.0x | 0.0 | 0.0 |
| Counters-Zipf fits NoWal | 493,523 | 466,954 | 0.9x | 0.0 | 0.0 |
| Postings-Zipf fits Sync | 9,620 | 19,882 | 2.1x | 0.0 | 0.1 |
| Postings-Zipf fits Batch | 15,769 | 408,902 | 25.9x | 0.3 | 0.0 |
| Postings-Zipf fits NoWal | 36,775 | 485,671 | 13.2x | 0.7 | 0.0 |
| Counters-Uniform 10x Sync | 10,940 | 19,946 | 1.8x | 10,471 | 0.1 |
| Counters-Uniform 10x Batch | 26,550 | 333,344 | 12.6x | 25,332 | 0.4 |
| Counters-Uniform 10x NoWal | 26,960 | 365,204 | 13.5x | 25,714 | 0.3 |
| Counters-Zipf 10x Sync | 13,992 | 20,004 | 1.4x | 6,089 | 0.1 |
| Counters-Zipf 10x Batch | 60,951 | 370,755 | 6.1x | 23,645 | 0.3 |
| Counters-Zipf 10x NoWal | 62,919 | 406,691 | 6.5x | 24,320 | 0.2 |
| Postings-Zipf 10x Sync | 9,878 | 19,967 | 2.0x | 3,449 | 0.1 |
| Postings-Zipf 10x Batch | 19,912 | 377,496 | 19.0x | 6,430 | 0.3 |
| Postings-Zipf 10x NoWal | 36,846 | 441,365 | 12.0x | 14,663 | 0.2 |

| Cell | Runs | ops/s | p50 us | p99 us | read IOPS | read MB/s | write IOPS | write MB/s | CPU % | keys checked |
|---|---|---|---|---|---|---|---|---|---|---|
| Counters-Uniform fits Sync Rmw | 3 | 15,993 (15,729-16,131) | 246 (244-250) | 314 (311-322) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 23,974 (23,585-24,177) | 132 (129-133) | 66 (64-68) | 37453 |
| Counters-Uniform fits Sync Blind | 3 | 20,556 (20,011-20,665) | 228 (227-233) | 297 (297-308) | 0.1 (0.1-0.1) | 0.0 (0.0-0.0) | 24,729 (24,089-24,839) | 136 (133-137) | 39 (38-40) | 47650 |
| Counters-Uniform fits Batch Rmw | 3 | 242,026 (234,771-252,600) | 971 (961-973) | 2,082 (1,888-2,096) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 7,090 (6,914-7,409) | 78 (75-82) | 422 (420-427) | 486751 |
| Counters-Uniform fits Batch Blind | 3 | 363,882 (345,427-371,456) | 1,119 (1,087-1,153) | 1,470 (1,448-1,611) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 5,879 (5,593-6,000) | 92 (89-93) | 207 (203-210) | 652611 |
| Counters-Uniform fits NoWal Rmw | 3 | 277,928 (268,027-282,764) | 13 (13-14) | 29 (29-30) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 302 (282-312) | 39 (37-40) | 507 (497-508) | 541326 |
| Counters-Uniform fits NoWal Blind | 3 | 384,989 (354,401-402,663) | 10 (9.6-11) | 20 (19-22) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 329 (324-337) | 43 (42-44) | 570 (567-574) | 684318 |
| Counters-Zipf fits Sync Rmw | 3 | 17,899 (17,227-18,472) | 241 (239-246) | 318 (306-342) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 23,581 (23,383-24,089) | 129 (128-132) | 60 (60-62) | 17402 |
| Counters-Zipf fits Sync Blind | 3 | 20,457 (20,029-20,616) | 228 (228-228) | 298 (297-384) | 0.1 (0.1-0.1) | 0.0 (0.0-0.0) | 24,636 (24,137-24,815) | 135 (133-136) | 38 (38-39) | 19393 |
| Counters-Zipf fits Batch Rmw | 3 | 421,194 (414,753-424,653) | 649 (645-655) | 1,135 (1,117-1,137) | 0.0 (0.0-0.1) | 0.0 (0.0-0.0) | 9,902 (9,891-10,024) | 84 (83-85) | 347 (347-351) | 221715 |
| Counters-Zipf fits Batch Blind | 3 | 413,882 (408,079-419,105) | 973 (951-988) | 1,257 (1,244-1,272) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 6,381 (6,293-6,464) | 64 (64-65) | 150 (149-152) | 217718 |
| Counters-Zipf fits NoWal Rmw | 3 | 493,523 (487,328-497,423) | 6.1 (6.1-6.3) | 22 (22-23) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 198 (189-201) | 26 (24-26) | 473 (470-475) | 249364 |
| Counters-Zipf fits NoWal Blind | 3 | 466,954 (416,437-475,067) | 8.2 (8.0-9.2) | 17 (16-19) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 165 (150-175) | 21 (19-22) | 502 (493-504) | 238376 |
| Postings-Zipf fits Sync Rmw | 3 | 9,620 (9,606-9,643) | 343 (339-343) | 1,000 (991-1,007) | 0.0 (0.0-0.1) | 0.0 (0.0-0.0) | 16,086 (16,085-16,130) | 335 (330-340) | 97 (95-97) | 7345 |
| Postings-Zipf fits Sync Blind | 3 | 19,882 (18,378-19,938) | 235 (231-242) | 308 (307-327) | 0.1 (0.1-0.1) | 0.0 (0.0-0.0) | 23,947 (22,243-24,024) | 132 (122-132) | 39 (39-42) | 11479 |
| Postings-Zipf fits Batch Rmw | 3 | 15,769 (15,638-15,850) | 22,184 (22,135-22,364) | 49,447 (48,988-49,545) | 0.3 (0.3-0.3) | 0.0 (0.0-0.0) | 7,609 (7,438-7,621) | 918 (896-920) | 192 (192-194) | 12378 |
| Postings-Zipf fits Batch Blind | 3 | 408,902 (332,559-416,417) | 958 (955-1,192) | 1,331 (1,232-1,636) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 6,451 (5,186-6,564) | 83 (59-83) | 128 (122-129) | 54964 |
| Postings-Zipf fits NoWal Rmw | 3 | 36,775 (36,579-36,785) | 36 (36-38) | 791 (763-792) | 0.7 (0.7-0.7) | 0.0 (0.0-0.0) | 8,877 (8,641-8,890) | 1,108 (1,078-1,109) | 514 (510-533) | 22293 |
| Postings-Zipf fits NoWal Blind | 3 | 485,671 (403,277-486,980) | 7.9 (7.8-9.5) | 16 (16-19) | 0.0 (0.0-0.0) | 0.0 (0.0-0.0) | 373 (309-383) | 48 (40-49) | 471 (459-473) | 56964 |
| Counters-Uniform 10x Sync Rmw | 3 | 10,940 (10,816-11,311) | 361 (357-381) | 511 (488-756) | 10,471 (10,352-10,826) | 82 (81-85) | 23,331 (22,809-24,243) | 128 (125-133) | 144 (63-148) | 25323 |
| Counters-Uniform 10x Sync Blind | 3 | 19,946 (19,910-20,190) | 232 (231-236) | 307 (304-318) | 0.1 (0.1-0.1) | 0.0 (0.0-0.0) | 24,004 (23,991-24,270) | 132 (132-134) | 39 (38-40) | 45082 |
| Counters-Uniform 10x Batch Rmw | 3 | 26,550 (25,767-27,299) | 7,811 (7,574-8,036) | 15,286 (14,811-15,827) | 25,332 (24,580-26,045) | 199 (193-205) | 798 (775-823) | 5.4 (5.2-5.7) | 75 (71-77) | 62301 |
| Counters-Uniform 10x Batch Blind | 3 | 333,344 (330,560-379,144) | 1,195 (1,077-1,214) | 1,660 (1,384-3,713) | 0.4 (0.0-0.5) | 0.0 (0.0-0.0) | 5,259 (5,219-6,000) | 67 (67-79) | 167 (166-182) | 751671 |
| Counters-Uniform 10x NoWal Rmw | 3 | 26,960 (26,614-27,616) | 149 (146-151) | 256 (241-263) | 25,714 (25,384-26,339) | 202 (200-207) | 6.4 (6.4-6.4) | 0.8 (0.8-0.8) | 78 (72-81) | 63131 |
| Counters-Uniform 10x NoWal Blind | 3 | 365,204 (355,266-398,091) | 11 (9.8-11) | 21 (20-22) | 0.3 (0.0-4.8) | 0.0 (0.0-0.2) | 238 (235-267) | 31 (30-34) | 531 (528-541) | 835660 |
| Counters-Zipf 10x Sync Rmw | 3 | 13,992 (13,879-14,118) | 266 (261-268) | 475 (470-547) | 6,089 (6,019-6,113) | 48 (47-48) | 23,202 (23,038-23,291) | 127 (126-128) | 60 (59-61) | 16432 |
| Counters-Zipf 10x Sync Blind | 3 | 20,004 (19,665-20,588) | 234 (228-237) | 305 (297-311) | 0.1 (0.1-0.1) | 0.0 (0.0-0.0) | 24,115 (23,741-24,782) | 132 (130-136) | 40 (39-41) | 22655 |
| Counters-Zipf 10x Batch Rmw | 3 | 60,951 (60,677-61,087) | 3,439 (3,426-3,457) | 7,385 (7,356-7,864) | 23,645 (23,501-23,673) | 186 (185-186) | 1,820 (1,812-1,825) | 12 (12-12) | 96 (90-97) | 60041 |
| Counters-Zipf 10x Batch Blind | 3 | 370,755 (368,863-385,740) | 1,104 (1,043-1,108) | 1,443 (1,389-1,484) | 0.3 (0.0-0.4) | 0.0 (0.0-0.0) | 5,722 (5,692-5,955) | 58 (58-61) | 148 (147-149) | 290888 |
| Counters-Zipf 10x NoWal Rmw | 3 | 62,919 (60,415-62,984) | 8.6 (8.2-8.6) | 206 (205-278) | 24,320 (23,437-24,320) | 191 (184-191) | 9.9 (9.9-11) | 1.1 (1.1-1.3) | 98 (91-98) | 61538 |
| Counters-Zipf 10x NoWal Blind | 3 | 406,691 (400,201-457,328) | 9.5 (8.4-9.6) | 19 (17-19) | 0.2 (0.0-0.3) | 0.0 (0.0-0.0) | 163 (161-182) | 21 (20-23) | 498 (496-508) | 312655 |
| Postings-Zipf 10x Sync Rmw | 3 | 9,878 (9,855-10,005) | 360 (356-361) | 870 (857-873) | 3,449 (3,444-3,488) | 26 (26-26) | 17,266 (17,209-17,480) | 287 (287-293) | 93 (91-93) | 9839 |
| Postings-Zipf 10x Sync Blind | 3 | 19,967 (19,714-20,810) | 234 (226-237) | 306 (295-311) | 0.1 (0.1-0.3) | 0.0 (0.0-0.0) | 24,064 (23,781-25,033) | 132 (131-138) | 40 (38-40) | 17443 |
| Postings-Zipf 10x Batch Rmw | 3 | 19,912 (19,841-20,080) | 14,230 (14,008-14,262) | 43,123 (42,893-44,466) | 6,430 (6,360-6,480) | 53 (53-57) | 7,349 (7,323-7,561) | 867 (863-893) | 210 (206-211) | 20341 |
| Postings-Zipf 10x Batch Blind | 3 | 377,496 (358,350-391,387) | 1,037 (992-1,128) | 1,503 (1,322-3,774) | 0.3 (0.0-0.3) | 0.0 (0.0-0.0) | 5,855 (5,559-6,071) | 63 (60-65) | 132 (126-136) | 166618 |
| Postings-Zipf 10x NoWal Rmw | 3 | 36,846 (36,273-37,317) | 50 (48-52) | 690 (684-691) | 14,663 (14,384-15,356) | 174 (170-189) | 4,253 (4,113-4,314) | 528 (511-535) | 266 (259-276) | 30838 |
| Postings-Zipf 10x NoWal Blind | 3 | 441,365 (408,032-441,609) | 8.7 (8.6-9.4) | 18 (17-19) | 0.2 (0.2-0.3) | 0.0 (0.0-0.0) | 220 (204-223) | 28 (26-29) | 481 (477-483) | 182625 |

### Reading the results

**Long values gain the most, even in memory.** The largest gain, 25.9x, is
posting lists that fit in memory, where neither mode reads the device to speak
of. To add one 8-byte id, the read-modify-write rewrites a list that starts at
512 bytes and grows with every hit. That costs about 58 KB of device writes
per operation, against 0.2 KB for the blind write. So we were wrong to expect a
gain only when the read costs I/O. The lists of hot terms keep growing through
the 30 s warmup and the 120 s window, so the 25.9x depends on the length of the
run.

**Small values gain when the read misses memory.** At ten times the memory cap,
each batched read-modify-write of a uniform counter costs about one device
read, 25,332 a second for 26,550 operations. The blind write costs almost
none, 0.4 a second, and runs 12.6x faster. Zipf keys hit the cache more often,
so their gain is about half that.

**A sync on every write hides most of it.** Every blind cell in that mode lands
near 20,000 operations a second across the four writers. The median operation
takes about 230 us from start to finish, sync included. Group commit is what
lets the rest of the gain through.

**It does little for small values in memory.** Uniform counters that fit gain
1.5x batched and 1.4x without a log. Zipf counters that fit gain nothing
batched or without a log, and 1.14x with a sync on every write. The batched
cells are level, 0.98x with overlapping runs, though the blind one uses less
than half the CPU. Without a log the blind write is slower in every run,
0.95x. Median latency can also rise: batched, it goes from 649 to 973 us for
Zipf counters and from 971 to 1,119 us for uniform ones.

**Reads are not measured.** A blind write leaves its work to a later read or
compaction. Nothing here times a read of a key with deltas on it, so these
numbers show the gain without the whole price.

## What BasisDB should do next

Finish the blind deltas the spec already describes
([01-mvcc.md](../../spec/01-mvcc.md#blind-deltas),
[14-storage.md](../../spec/14-storage.md#blind-deltas)), for add, max and min
on keys whose schema fixes the value as bytes. No new operation or format is
needed.

The atomic mutations of [#33](https://github.com/dedalus-labs/basisdb/pull/33)
removed the client's read, its compare and its retries. The entry carries the
mutation, and the value is computed when the entry applies. The sorted-run
engine then went further and stores add, max and min as deltas. What is left is
the read this experiment is about. For each of them the applier still reads the
key, in [`apply.rs`](../../basisdb-storage/src/apply.rs):

- `check_atomic` reads it to refuse a mutation on a document.
- While any watch is open on the range, `write` reads it again to put the
  resulting value in the event.

The spec needs neither. A key whose schema fixes its value as bytes has no type
to check, and the change stream folds deltas itself. Until BasisDB can fix a
key's type that way, the first read has to stay.

The typed IR does not change. The Mutate class keeps its lowering, `C = []`,
`S = [atomic(k, op, param)]` on raw bytes
([07-sql-kv-unification.md](../../spec/07-sql-kv-unification.md#classification)).
A write is blind only when no compare or read in its transaction covers the
key, whether it names the key or a range that holds it.

| Operation | Blind | Why |
|---|---|---|
| Add, max, min | Yes, on a key the schema fixes as bytes | Associative at one width. The counter rows are the closest match. |
| Put | Already, if it does not ask for the previous value | Applying it reads the key only while a watch is open. |
| Append if it fits | No | Its size check depends on the value below it. |
| Checked add, JSON update | No | The value decides the reply, and whether the write is refused. |
| Row writes with a guard | No | The compare on the key reads it. |
| Index postings | Yes, once they exist | The spec stores a posting as a delta whose count folds by addition. This experiment merges growing id lists instead, so its posting rows do not measure that format. |

Three differences keep these numbers from predicting BasisDB's gain. It applies
a range's log on one serial path, where a read that misses the cache delays
every write behind it, while this experiment has four parallel writers. Its
groups are not a fixed 100 operations. And a write there also pays for
replication and the API. A hot counter that stays in memory should expect
little.

Before BasisDB claims a gain, it needs these measurements on BasisDB itself:

- Store reads per applied entry, which must be 0 for a blind write.
- Atomic adds per second and syscalls per committed transaction, on 1 and 3
  nodes, before and after, for a hot counter, for uniform keys in the cache and
  for uniform keys larger than it.
- p50 and p99 of a read of a key under many deltas, before and after
  compaction folds them.
- The same adds with a watch open on the range.

[#314](https://github.com/dedalus-labs/basisdb/issues/314) tracks this work.
