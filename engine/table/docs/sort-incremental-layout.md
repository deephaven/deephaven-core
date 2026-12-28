# Refreshing sort: initial layout, interleaving and gaps

This document describes how a refreshing `sort()` assigns output row keys. The initial sort places its rows in runs
separated by free keys (gaps). Each update then interleaves the added rows with the rows already in the result, and
creates new gaps where they keep later inserts cheap. The layout was introduced in DH-24544.

| | |
|---|---|
| **Classes** | `SortOperation` (initial layout), `SortListener` (placement, the interleave, spread mode) |
| **Output storage** | the sort row redirection, a `LongSparseArraySource` that maps output row keys to input row keys; and the reverse lookup, a hash map from input row keys to output row keys |
| **Settings** | `QueryTable.intradaySort.initialLayout.*` (runs and sub-runs), `QueryTable.intradaySort.rebalance.*` (midpoint, spread mode), `QueryTable.intradaySort.placeRunsBeforeNextRow` |
| **Benchmark** | `SortLayoutBenchmark` (`engine/benchmark`) |
| **Tests** | `QueryTableSortTest` (layout shape, sub-runs, bounded spread, placement runs) |

## The output key space

A sorted result's row set is not the positions `0..n-1`. Each row has an output row key, and the result's row set is
the set of those keys in sorted order. Keys need only be increasing, not consecutive, so the result can keep free keys
between rows. An insert that lands next to a free key costs one write. An insert into a stretch of consecutive keys
has to move rows: every row between the insertion point and the next free key shifts by one key, and each moved row
costs a redirection write, a reverse lookup update and a shift entry in the downstream update.

So the layout decides the cost of every later insert. The sort shapes it in two places: once, when it lays out its
initial rows, and again during updates, when an insert into a crowded area spreads the rows around it out with gaps.

Memory follows the same layout. The redirection keeps its values in blocks of 1,024 keys and allocates a block the
first time one of its keys is written. A block costs the same whether one key or all 1,024 hold rows, so what matters
for memory is how many blocks hold rows, not the key span. A result whose rows are packed into full blocks costs one
block per 1,024 rows however far apart those blocks lie.

## Initial layout

The initial layout adapts to two pairs of settings, each a size and a stride: the size is how many consecutive keys
hold rows, and the stride is how many keys lie between the start of one group and the start of the next.

| Setting | Default | Meaning |
|---|---|---|
| `initialLayout.runSize` | 1,024 | keys per run |
| `initialLayout.stride` | 16,384 | keys from the start of one run to the start of the next |
| `initialLayout.subRunSize` | 28 | rows per sub-run inside a run |
| `initialLayout.subRunStride` | 32 | keys from the start of one sub-run to the start of the next |
| `rebalance.midpoint` | 2^35 | the key the layout is centered on |

**Runs.** With the defaults, a run of 1,024 keys starts every 16,384 keys. The other 15,360 keys of each stride start
out free. Inside the run, sub-runs (below) leave 128 of the 1,024 keys free, so a run holds 896 rows:

```
| run: 1,024 keys, 896 rows | 15,360 free keys .................... | next run ...
```

The first run starts at a multiple of the stride, so each run lies in exactly one redirection block and the free keys
between runs lie in blocks that are never allocated. Without sub-runs, a run holds 1,024 rows and the layout costs the
same memory as packing the rows densely; with the default sub-runs it costs 14% more.

**Sub-runs.** When `0 < subRunSize < subRunStride <= runSize`, each run is split into sub-runs: a sub-run of
`subRunSize` rows starts every `subRunStride` keys, and the keys between sub-runs are free. With the defaults, 28 and
32, a run is thirty-two sub-runs of 28 rows, each followed by 4 free keys:

```
| 28 rows, 4 free | 28 rows, 4 free | ... 32 sub-runs ... | 15,360 free keys ... | next run ...
```

When the sub-run stride does not divide the run size, the last sub-run of each run is cut short to the keys that are
left. Any other combination of the two settings (either one 0 or less, a size not smaller than its stride, or a stride
larger than the run) fills every run completely.

Sub-runs trade memory for cheaper first inserts. A row inserted into a full run has no free key near it, so every row
from the insertion point to the end of the run moves, about 512 rows on average, and the run spills into the next block.
With sub-runs, a first insert moves only the rest of its own sub-run, about 14 rows at 28 in 32, and stays in its block.
The price is blocks: a run of 896 rows needs 14% more runs, and so 14% more blocks, than a run of 1,024. The result's
row set also grows, as each sub-run is a separate range (see "Row set memory" below). Setting either sub-run setting to
0 turns sub-runs off.

**A layout with no runs.** `runSize` of 0 or less lays every row out densely in one run.

**Centering.** The layout is centered on the midpoint key, then moved up to the next multiple of the stride, and is
never closer than one stride to key 0. Rows added before the first row take keys below it; rows added after the last row
take keys above it. With the default settings a run holds 896 rows, so 2^31 rows span about 2^35.2 keys and fit centered
on the 2^35 midpoint; a layout of more than about 3.76 billion rows would start one stride above key 0.

## Placing an update's rows

`SortListener.onUpdate` handles each update in this order:

1. **Removes.** Removed rows are looked up in the reverse lookup, cleared from the redirection, and removed from the
   result's row set. Their keys become free.
2. **Upstream shifts.** Shifts in the input change input row keys, not output keys, so they only rewrite the
   redirection's values and the reverse lookup.
3. **Placement.** Added rows, and modified rows whose sort columns changed, are sorted by the sort columns. Each one is
   placed by a binary search of the result's row set (`binarySearchValue`, galloping from the previous search). The
   search compares the new row's current values against each result row's previous values, through the redirection's
   previous values, and breaks ties by input row key, so the sort stays stable. The search returns the result row the
   new row goes after.

   With `placeRunsBeforeNextRow` on (the default), after one search the placement loop gallops over the following new
   rows against the result row after that placement. Every new row that sorts before that row gets the same placement
   with no further search. Both settings place every row at the same position; only the number of comparisons differs.
4. **Modifications that keep their place.** A modified row whose new placement is its current key is reported as a
   modification, not moved.
5. **The interleave**, below, writes the added and moved rows and builds the downstream added rows and shifts.

## The interleave

Placement gives each new row the key of the result row it goes after. The interleave turns that into output keys,
moving existing rows where needed. It splits the new rows at the result's median key into two queues, and processes
each with `performUpdatesInDirection`: the queue below the median walks downward toward key 0, and the queue above it
walks upward. Each queue moves rows away from the median, so the two never move the same row, and an insert never moves
more than the rows between it and the end of the result in its direction.

Each queue keeps a destination key, `destKey`, the next key it will write, and walks its new rows in order:

- **Writing a new row.** The new row is written at `destKey`, and `destKey` advances one key in the queue's direction.
- **The backlog.** When `destKey` reaches a key that already holds a result row, that row has to move. Rows at or
  behind `destKey` that have not yet been written are the backlog. Each backlog row is written at `destKey` in order,
  recorded as a shift, and `destKey` advances again.
- **Draining.** The backlog empties when `destKey` reaches a free key before the next existing row, or when the next
  new row sorts before the next backlog row, in which case the new row is written first and the backlog continues
  after it. New rows and moved rows are thus written in one merged order, which is the interleave.
- **Shift data.** Consecutive moved rows with the same delta coalesce into one shift range. When the backlog empties
  the queue stops coalescing, because the rows it skips over did not move.

Redirection writes go through `SortMappingAggregator`, which batches them and updates the reverse lookup. After both
queues finish, `releaseVacatedStorage` releases the redirection blocks that no longer hold a row.

**Past the last row.** When a queue's new rows go past the last existing row in its direction, nothing remains to
move. The queue writes the rest of its rows there, leaving a gap of `rebalance.gapSize` keys after the first
`rebalance.rangeSize / 2` rows and after every `rebalance.rangeSize` rows from then on, so that later rows appended at
that end also find free keys.

## Gaps during updates: spread mode

Writing rows densely is cheap for one update and expensive for the next: a later insert into the same stretch moves
every row up to the next free key. Spread mode writes rows with gaps instead, so that the area an update touched keeps
free keys for later inserts.

**When it starts.** Before writing a new row, the queue looks at a window of `rebalance.spreadWindow` keys (128) from
the row's placement (when the setting is 0 or less, the window is the square root of the result's size). It counts the
new rows placed in the window and the existing rows from the backlog's start to the window's end. When that count
reaches the window's length, the area cannot absorb the new rows without moving rows past the window, and the queue
writes this stretch in spread mode.

**What it writes.** In spread mode the queue counts the rows it writes. A gap is due after the first
`rebalance.rangeSize` rows (64) and after every 64 rows from then on: at that point the queue may skip
`rebalance.gapSize` keys (64) before writing the next row. Bounded spread, below, decides whether a due gap is left or
skipped; either way, the next gap is due 64 rows later. When every due gap is left, the stretch is written as 64 rows,
64 free keys, 64 rows and so on.

A gap is a run of keys the queue skips. An existing row whose key falls in a gap is evicted: its redirection slot is
cleared, and because it is now behind `destKey` it joins the backlog and is written after the gap. So each gap pushes
up to 64 more rows into the backlog, and spread mode continues until a free stretch absorbs the backlog.

**Bounded spread.** With `rebalance.boundedSpread` on (the default), gaps adapt to how crowded the keys ahead are:

- Inside the window that started spread mode, every due gap is left.
- Past the window, a due gap is left only while the rows the queue still has to place do not fit in the free keys
  ahead. The rows to place are the backlog plus the new rows near `destKey`. The keys ahead are a lookahead of
  `SPREAD_LOOKAHEAD_MULTIPLE` (4) times that count, and at least `rebalance.spreadLookaheadWindows` windows (one).
  They fit when at most three quarters of the lookahead already holds rows. The check is made again at every due gap.

So spread mode spaces out the area the insert landed in, and stops inserting gaps as soon as the rows ahead have room
to absorb the backlog. With bounded spread off, spread mode leaves every due gap until its pass ends, however much room
lies ahead.

**Spread mode and the layouts.** Without sub-runs, the first insert into a full 1,024-row run of the initial layout
moves the rows between the insertion point and the end of the run in the queue's direction into the free keys beyond
that end. The window around the insert is full, so spread mode rewrites that stretch as 64 rows and 64 free keys: the
moved rows spread over about twice as many keys and, once they leave the run's own block, into a neighbouring
redirection block. With sub-runs, the first insert stays within the sub-run's free keys, and spread mode starts only
once the 4 free keys after a sub-run are used up.

## Cost model

- **Per moved row**: one redirection write, one reverse lookup put (a random hash map access, usually a cache miss),
  and a shift entry. Comparisons are a small part of an update; the moved rows dominate.
- **Per insert into a full run**: up to the rest of the run, about 512 rows on average for a 1,024-row run without
  sub-runs. Into a full sub-run of 28: about 14.
- **Per insert near free keys**: one write.
- **Memory**: one redirection block per block of keys that holds a row, plus the reverse lookup, which holds one entry
  per row whatever the layout, plus the result's row set, which grows with the number of ranges. The key span does not
  cost memory.

## Measured behaviour

All measurements were taken on an Intel i9-14900K. The JMH runs were pinned to the two hardware threads of one
performance core and used JDK 21. "Dense, unbounded" is the layout and spread mode before DH-24544: rows on consecutive
keys, and spread mode started by a window of the square root of the result's size, with every due gap left.

### Random inserts into a large sort

The script attached to DH-24544 sorts 24,000,000 rows on a random double, then adds 5 random rows a second for 10
cycles. Its per-cycle output, from an embedded Python server:

| Layout | Key span after the initial sort | Density | Shift ranges per cycle | Keys shifted per cycle | Sort ms per cycle |
|---|---:|---:|---:|---:|---:|
| dense (before DH-24544) | 24,000,020 | 1.000 | 5, and 352,829 and 360,592 in cycles 3 and 6 | 95 to 182, and 11,397,569 and 11,680,224 in cycles 3 and 6 | 1 to 2, and 970 and 865 in cycles 3 and 6 |
| 1024/16384, no sub-runs | 383,992,335 | 0.063 | 11 to 17 | 1,684 to 3,528 | 3 to 6 |
| 1024/16384, sub-runs 112/128 | 438,846,185 | 0.055 | 5 | 112 to 370 | 2 to 5 |
| 1024/16384, sub-runs 56/64 | 438,846,193 | 0.055 | 5 | 104 to 180 | 2 to 4 |
| 1024/16384, sub-runs 28/32 (default) | 438,846,197 | 0.055 | 5 | 35 to 86 | 2 to 5 |
| 1024/16384, sub-runs 14/16 | 438,846,199 | 0.055 | 4 to 5 | 13 to 52 | 1 to 4 |
| 1024/16384, sub-runs 7/8 | 438,846,188 | 0.055 | 4 to 5 | 14 to 23 | 1 to 5 |

The dense layout has no free keys. Its key span doubles in the first cycle, and in cycles 3 and 6 a single update shifts
about 11.5 million keys, nearly half the table, for 5 added rows. With the gapped layout no cycle shifts more than 3,528
keys.

### SortLayoutBenchmark

Each case adds rows to a sorted table of 1,000,000 or 10,000,000 rows for 100 cycles, with `search=nextRow` (placement
runs on). Times are milliseconds for the 100 cycles, the mean of two forks of five iterations. The 99.9% error bars are
about 20% of the mean at 1,000 rows per cycle, and up to 65% for a few cases. The workloads are:

- `uniform`: rows at random places in the whole table.
- `hotspot`: rows at random places in one area narrower than the gap between two original rows, so each lands among the
  rows the workload has already added. Its cost per cycle grows the longer it runs; 100 cycles shows only its cheapest
  part.
- `hammer`: every row immediately after the previous new row, so one insertion point takes all the traffic.
- `feed`: sorted by symbol then time; each row goes near the end of one of 10,000 symbol groups, chosen uniformly.
- `feedZipf`: like `feed`, with a few symbols taking most of the rows.

At 1 row per cycle every gapped layout takes 27 to 65 ms, against 87 to 2,611 ms for the dense layout; the differences
between gapped layouts there are within the error bars. At 1,000 rows per cycle:

| Rows | Workload | dense, unbounded | 64/128, unbounded | 64/128, bounded | 1024/16384 no sub-runs, unbounded | 1024/16384 no sub-runs, bounded |
|---|---|---:|---:|---:|---:|---:|
| 1M | uniform | 636 | 466 | 481 | 1,041 | 831 |
| 1M | hotspot | 723 | 686 | 392 | 291 | 392 |
| 1M | hammer | 2,961 | 2,985 | 156 | 123 | 107 |
| 1M | feed | 588 | 455 | 482 | 1,581 | 780 |
| 1M | feedZipf | 820 | 709 | 361 | 929 | 494 |
| 10M | uniform | 1,689 | 575 | 566 | 3,448 | 2,181 |
| 10M | hotspot | 5,572 | 4,763 | 331 | 247 | 300 |
| 10M | hammer | 11,622 | 10,525 | 141 | 64 | 64 |
| 10M | feed | 2,674 | 594 | 599 | 3,524 | 1,069 |
| 10M | feedZipf | 3,070 | 1,431 | 424 | 1,879 | 724 |

- Bounded spread is what makes concentrated inserts cheap. With the same 64/128 layout, `hammer` at 10M takes 10,525 ms
  unbounded and 141 ms bounded.
- The 1024/16384 layout without sub-runs is the slowest gapped layout on `uniform` and `feed`, and at 1M it is slower
  than the dense layout (831 against 636 ms on `uniform`). On `uniform` at 1M there are about 1,000 runs and 1,000
  random inserts a cycle, so nearly every insert is the first one into a full run, and moves on average half of it.

#### Sub-runs

The same 1,000-rows-per-cycle cases with the 1024/16384 layout and bounded spread, by sub-run size and stride ("none" is
the layout without sub-runs):

| Rows | Workload | none | 48/64 | 56/64 | 60/64 | 96/128 | 112/128 | 120/128 | 224/256 | 240/256 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1M | uniform | 831 | 422 | 509 | 699 | 511 | 597 | 747 | 734 | 803 |
| 1M | hotspot | 392 | 351 | 354 | 351 | 363 | 366 | 375 | 360 | 357 |
| 1M | hammer | 107 | 78 | 73 | 80 | 84 | 85 | 83 | 82 | 77 |
| 1M | feed | 780 | 456 | 555 | 725 | 520 | 621 | 761 | 714 | 784 |
| 1M | feedZipf | 494 | 364 | 418 | 465 | 381 | 418 | 465 | 444 | 466 |
| 10M | uniform | 2,181 | 547 | 550 | 552 | 695 | 708 | 726 | 1,638 | 1,773 |
| 10M | hotspot | 300 | 308 | 305 | 313 | 296 | 284 | 296 | 295 | 277 |
| 10M | hammer | 64 | 69 | 69 | 68 | 65 | 70 | 63 | 59 | 68 |
| 10M | feed | 1,069 | 601 | 753 | 1,067 | 784 | 791 | 996 | 923 | 945 |
| 10M | feedZipf | 724 | 443 | 480 | 537 | 480 | 528 | 555 | 646 | 659 |

Redirection blocks at 10M rows, after the initial sort and after the 100 cycles of each workload:

| Rows | Workload | none | 48/64 | 56/64 | 60/64 | 96/128 | 112/128 | 120/128 | 224/256 | 240/256 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10M | (initial) | 9,766 | 13,021 | 11,161 | 10,417 | 13,021 | 11,161 | 10,417 | 11,161 | 10,417 |
| 10M | uniform | 19,532 | 15,529 | 13,604 | 12,791 | 17,070 | 14,908 | 14,040 | 22,186 | 20,759 |
| 10M | hotspot | 9,932 | 13,186 | 11,323 | 10,581 | 13,186 | 11,323 | 10,581 | 11,323 | 10,581 |
| 10M | hammer | 9,903 | 13,133 | 11,277 | 10,541 | 13,133 | 11,277 | 10,541 | 11,277 | 10,541 |
| 10M | feed | 19,482 | 13,340 | 12,247 | 18,133 | 13,657 | 12,115 | 17,595 | 16,392 | 16,181 |
| 10M | feedZipf | 13,066 | 13,567 | 12,086 | 12,116 | 13,825 | 12,282 | 12,177 | 14,092 | 13,424 |

- Sub-runs make `uniform` and `feed` faster, up to 4 times at 10M `uniform`. The exceptions are the densest settings at
  10M `feed` and 240/256 at 1M `feed`, which match none. `hotspot` and `hammer` change by less than the error bars,
  apart from 1M `hammer`, which is about 25% faster with sub-runs.
- Without sub-runs, `uniform` and `feed` double the blocks over 100 cycles: spread mode moves rows out of a full run's
  block into its neighbours. Sub-runs keep the first inserts inside the run's own block.
- On `uniform`, at the same initial cost, a sub-run stride of 64 does better than one of 128, and both better than 256.
  56/64 and 112/128 both start with 14% more blocks than none; at 10M `uniform` 56/64 takes 550 ms and ends with 13,604
  blocks, 112/128 708 ms and 14,908 blocks.
- The densest settings, 60/64 and 120/128 (7% more initial blocks), use up their free keys on 10M `feed`: 1,067 and 996
  ms, and about 18,000 blocks, close to none.

#### Finer sub-runs

Sub-runs of 56/64, 28/32, 14/16 and 7/8 all hold 896 rows per run and start with the same blocks; they differ only in
how many free keys sit together after each sub-run (8, 4, 2 or 1). A second run, from a later build, with the same
settings (at 1 row per cycle every one of them takes 29 to 41 ms):

| Rows | Workload | none | 56/64 | 28/32 | 14/16 | 7/8 |
|---|---|---:|---:|---:|---:|---:|
| 1M | uniform | 783 | 498 | 424 | 428 | 430 |
| 1M | hotspot | 349 | 347 | 341 | 332 | 339 |
| 1M | hammer | 111 | 80 | 77 | 80 | 76 |
| 1M | feed | 766 | 556 | 518 | 534 | 534 |
| 1M | feedZipf | 468 | 391 | 391 | 401 | 399 |
| 10M | uniform | 2,092 | 503 | 466 | 454 | 460 |
| 10M | hotspot | 287 | 289 | 286 | 276 | 286 |
| 10M | hammer | 75 | 62 | 60 | 67 | 66 |
| 10M | feed | 1,007 | 682 | 681 | 709 | 729 |
| 10M | feedZipf | 694 | 433 | 433 | 437 | 476 |

Redirection blocks at 10M rows:

| Rows | Workload | none | 56/64 | 28/32 | 14/16 | 7/8 |
|---|---|---:|---:|---:|---:|---:|
| 10M | (initial) | 9,766 | 11,161 | 11,161 | 11,161 | 11,161 |
| 10M | uniform | 19,532 | 13,604 | 12,617 | 11,956 | 11,600 |
| 10M | hotspot | 9,932 | 11,323 | 11,323 | 11,323 | 11,323 |
| 10M | hammer | 9,903 | 11,277 | 11,277 | 11,277 | 11,277 |
| 10M | feed | 19,482 | 12,247 | 12,224 | 12,156 | 12,159 |
| 10M | feedZipf | 13,066 | 12,086 | 12,036 | 11,997 | 12,003 |

- Below 56/64 the times are level within the error bars; on `uniform` the finer settings are up to 15% faster.
- On `uniform` the finer settings end with fewer blocks, 11,600 at 7/8 against 13,604 at 56/64: a first insert finds a
  free key closer by, so fewer rows leave the run's block. The other workloads end the same.
- In the script from DH-24544 the keys shifted per cycle fall from 104 to 180 at 56/64 to 35 to 86 at 28/32 and 14 to 23
  at 7/8.

### Row set memory

The result's row set holds one range per sub-run, so finer sub-runs cost row set memory. The initial layout's row set,
measured as the heap retained by copies of it:

| Layout | Bytes per row | 10M rows | 24M rows | RSP containers per 65,536 keys |
|---|---:|---:|---:|---|
| dense (before DH-24544) | ~0 | 66 B | 66 B | one single range, no containers |
| 1024/16384, no sub-runs | 0.023 | 225 KB | 545 KB | run container of 4 runs, 19 B |
| sub-runs 112/128 | 0.057 | 569 KB | 1.37 MB | run container of 32 runs, 131 B |
| sub-runs 56/64 | 0.093 | 927 KB | 2.22 MB | run container of 64 runs, 259 B |
| sub-runs 28/32 (default) | 0.164 | 1.64 MB | 3.94 MB | run container of 128 runs, 515 B |
| sub-runs 14/16 | 0.307 | 3.07 MB | 7.37 MB | run container of 256 runs, 1,027 B |
| sub-runs 7/8 | 0.593 | 5.93 MB | 14.2 MB | run container of 512 runs, 2,051 B |

Each halving of the sub-run size about doubles the row set. It stays small next to the redirection: at 10M rows the
redirection is 9,766 blocks of 8 KB (about 80 MB) without sub-runs and 11,161 blocks (about 91 MB) with them, so the
default's row set is under 2% of it, and 7/8's about 6.5%. The tracking row set keeps a second copy for previous values
during a cycle.

## Traps

- **The key span is not memory.** A default layout of 24M rows spans about 439M keys but allocates only 14% more
  redirection blocks than a dense layout. Comparing key spans between layouts says nothing about memory; compare blocks.
- **Keys below the first row are not reclaimed.** Rows inserted before the first row take keys below it, one or more
  per row, and nothing moves the layout back up. A table that keeps adding rows that sort first, such as a descending
  sort of a timestamp over a rolling window, uses up keys toward 0, and the update that reaches key 0 fails with an
  `IllegalStateException`. With the default midpoint that takes about 2^35 keys.
- **A modified row that moves toward the front is reported as moved.** Placement compares the new values against the
  previous values of every row, including the row's own previous values, so a modified row whose sort value moved
  toward the front without passing its predecessor is placed after the predecessor's slot, not in its own. It is
  reported as a remove and an add (and often a shift) rather than a modification, and when it is the first row it
  takes a key below the first row.
- **A dense layout with bounded spread.** Bounded spread stops leaving gaps once the backlog fits ahead. On a dense
  layout nothing fits ahead, so every insert moves the rest of the dense stretch, and the stretch stays mostly dense
  for the next insert. Bounded spread is meant for a layout that starts with free keys.
