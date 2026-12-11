# Barrage viewport requests and subscription growth

How `BarrageMessageProducer` serves a viewport request as soon as possible, how a full subscription
grows to the whole table over several snapshots without stalling the update graph, how one snapshot
round's row budget is shared between the two, and the order in which a propagation phase writes to
the phase's subscribers. Ticket: DH-24155.

Code: `server/src/main/java/io/deephaven/server/barrage/BarrageMessageProducer.java`, mainly
`updateSubscription`, `updateSubscriptionsSnapshotAndPropagate`, `reserveSnapshotPositions`,
`finalizeSnapshotForSubscriptions` and `forEachInParallel`.

## The problem

A subscription that is new, or whose viewport, columns or direction changed, needs rows the producer
has not yet sent to the subscription. The producer sends those rows in snapshots. `ConstructSnapshot`
first takes a snapshot concurrently with the update graph, without a lock, and discards the attempt
when the table ticks during the attempt. After `ConstructSnapshot.maxConcurrentAttempts` failed
attempts (2 by default), or after a single failed attempt lasting longer than
`ConstructSnapshot.maxConcurrentAttemptDurationMillis` (5 s by default), the snapshot takes the
update graph's shared lock. No update cycle runs until the locked snapshot finishes, so every table
on the update graph stops ticking, not only the subscribed table. A large snapshot of a ticking
table is the most likely to fail concurrently and holds the lock the longest, so the producer caps
the size of each snapshot.

The cap is on the snapshot, the one step that can stall the rest of the engine, not on the rows the
producer delivers. Writing a snapshot's rows to subscribers runs on the producer's propagation
threads and never holds the update graph's lock, so delivery cannot stall the engine, and one
snapshotted row may go to every subscription that needs the row.

The two kinds of subscription pull against that cap in opposite directions:

- **Viewport requests must be served as soon as possible.** A viewport usually backs a UI. When a
  user scrolls, the UI asks for a new viewport, and the user waits for the rows. A viewport filled
  over several snapshots shows the user a partial view, so viewport requests take priority over
  full subscriptions. A viewport request still needs a limit: a viewport covering most of a large
  table would otherwise take a snapshot of that size.
- **Full subscriptions can wait, and grow.** A full subscription that needs more rows than one
  snapshot allows **grows** over several snapshots, behind the viewport requests. Growth has its own
  hazards:
  - **Oversized snapshots.** Every row a round snapshots adds to the snapshot's size, and to the
    chance the snapshot falls back to the update graph's lock. A round's full-subscription rows must
    stay within the budget, whatever the table does between planning the round and taking the
    snapshot.
  - **Tables that grow faster than the budget.** A table can gain more rows per round than a round
    may snapshot. A full subscription whose completion depends on catching up to the end of the
    table then never completes, and keeps costing a snapshot every round. Completion must not depend
    on the table's growth rate.
  - **Several full subscriptions growing at once.** Growing full subscriptions share whatever
    budget the viewport requests leave. Positions that hold no rows must not use up the budget, a
    row reserved once must serve every subscription that needs the row, and a full subscription that
    started early must not wait for a full subscription that started later.
  - **Wide subscriptions.** The budget is set in cells, and a subscription to many columns gets few
    rows per round. Rounding the row count down to zero would snapshot nothing, and a full
    subscription that gains no rows never completes.

## Terms

- **Position:** a row's index in the table's current order, 0 to size − 1. A reverse viewport counts
  positions from the end of the table, so position 0 is the last row.
- **Viewport:** a set of positions, never row keys. Every row set the producer keeps to track what a
  subscription has or needs is in position space: a viewport subscription's viewport, a growing full
  subscription's viewport, and the remaining positions.
- **Viewport subscription:** a subscription to a viewport, usually backing a UI.
- **Full subscription:** a subscription to every row of the table.
- **Viewport request:** a new viewport subscription, or a change to the positions, columns or
  direction of an existing viewport subscription. Starting with the next snapshot round, a viewport
  request takes up to a whole budget of positions (`B`, defined under **Row budget `B`** below) each
  round, ahead of every full subscription. A viewport of at most `B` positions arrives in one round;
  a larger viewport arrives over several rounds.
- **Growing full subscription:** a full subscription, new or with changed columns, that does not yet
  hold every row.
- **Stable subscription:** a subscription that holds every row the subscription asked for. A stable
  subscription receives only deltas and takes no snapshot budget.
- **Remaining positions** (`growingRemainingViewport`), also called the **remaining set**: the
  positions a viewport request or a growing full subscription has not yet received. A viewport
  subscription with a pending viewport request has remaining positions until the request's last
  snapshot, and is therefore marked `isGrowingViewport`. Despite the name, a full subscription with
  remaining positions is also marked `isGrowingViewport` until the subscription holds the whole
  table. The `isGrowingViewport` flag's Javadoc lists what the flag drives.
- **Snapshot round:** one pass of `updateSubscriptionsSnapshotAndPropagate` that plans a snapshot for
  the pending viewport requests and growing full subscriptions, takes the snapshot, and writes the
  snapshot to those subscriptions.
- **Row budget `B`:** the number of rows a round's snapshot aims for,
  `max(1, clamp(snapshotTargetCellCount, minSnapshotCellCount, maxSnapshotCellCount) / C)`, where
  `C` is the number of columns the round's subscriptions ask for, at least 1. The producer tunes
  `snapshotTargetCellCount` after each snapshot that includes rows, toward
  `BarrageUtil.targetSnapshotPercentage` of the update graph's target cycle duration, not of the
  subscription's update interval. `B` limits what a round snapshots, never what the round delivers.
- **`T`:** the table size when a round is planned, read from `parentTableSize` under the producer's
  lock.

## Design

### Scheduling a viewport request

`updateSubscription` records the request as the subscription's pending change and schedules the
producer's propagation job immediately, without waiting for the update interval. The job's next
snapshot round serves the request. The producer runs one propagation job at a time, so a request
that arrives while a job is running waits for that job to finish, and the request is served in the
next round.

### One snapshot round

1. **Order.** The round takes the viewport requests first, then the growing full subscriptions
   sorted by remaining positions, fewest first. Full subscriptions in one direction grow from
   position 0 upward, so a full subscription that started later still needs every position an
   earlier full subscription needs, and the rows reserved for the full subscription nearest
   completion serve every full subscription in that direction. Sorting each round makes the order
   independent of the order the producer holds the subscriptions in (an order that changes when a
   subscription is removed).
2. **Viewport requests.** Each viewport request first takes the positions earlier requests already
   reserved this round, then reserves up to `B` more remaining positions, taking the positions below
   `T` first, however little of the budget earlier requests left. Each request's cap is the whole
   budget, not what remains of the budget, so a viewport request never waits for another viewport
   request. Only the positions below `T` count against the budget, which may go below zero, leaving
   nothing for full subscriptions. The positions at or past `T` hold no rows at planning and cost
   the full subscriptions nothing, but count against the request's own cap, so the rows the
   request's reservations snapshot stay within `B` however many rows the table gains before the
   snapshot. The cap limits the rows a request adds to the snapshot, not the rows the request
   receives. Positions that other requests reserved cost the snapshot nothing more, so a request can
   receive more than `B` rows in a round. When the viewport requests together exceed `B`, the
   producer logs the overrun at debug level.
3. **Growing full subscriptions.** While budget remains, each growing full subscription takes the
   positions already reserved, then reserves remaining positions below `T`, up to the budget left. A
   full subscription never reserves a position at or past `T`.
4. **Catch-up pass.** Every subscription in the round takes the remaining positions that
   subscriptions later in the round reserved, so a position reserved once serves every subscription
   that needs the position in that direction.
5. **Snapshot.** The producer snapshots the reserved positions of the subscriptions' columns.
6. **Finalize.** Under the producer's lock, using the `parentTableSize` that matches the snapshot,
   `finalizeSnapshotForSubscriptions` moves each growing full subscription's remaining positions at
   or past `parentTableSize` into the subscription's viewport. The snapshot held no rows there, and
   once `promoteSnapshotToActive` scopes the deltas to the new viewport, every row later added at
   those positions reaches the subscription as an ordinary delta. Every subscription whose
   remaining set is now empty, or holds only positions at or past `parentTableSize`, becomes stable,
   a viewport request included. The subscription's viewport becomes the target viewport (`null` for
   a full subscription), and a client detects completion from that `null`. Blink tables are excluded
   from the move, and a full subscription to a blink table is stable after the first snapshot,
   because a blink table's snapshot is empty.
7. **Write.** The producer writes the snapshot to each subscription, viewport subscriptions first
   (see [Write order](#write-order)).

Rows the table gains between planning (steps 1–4, `T`) and the snapshot (step 5) sit at positions
from `T` up to the snapshot's table size. No full subscription reserved those positions, and each
viewport request reserved at most `B` positions in all, so the rows snapshotted for each viewport
request and the full-subscription rows stay within `B` however fast the table grows.
The positions no subscription reserved stay in the remaining set until a later round, which plans
with a larger `T`.

### Position space for a growing full subscription

A growing full subscription has a viewport too, a set of positions like any other viewport, until
the subscription completes and the viewport becomes `null`. The viewport and the remaining positions
together always cover every position from 0 to `Long.MAX_VALUE - 1`. A round moves positions from
the remaining set into the viewport, and nothing moves positions back. So the remaining set only
shrinks, and the subscription completes when the remaining set is empty.

Rows move between positions as the table changes. A row inserted in the middle of the table shifts
every later row up by one position, which can move a row the subscription holds into a remaining
position, or a row the subscription lacks into the viewport. The deltas scoped to the viewport carry
those moves, and a later round snapshots whatever row then sits at a remaining position. When the
remaining set is empty the viewport covers every position, so the subscription holds every row of
the table.

### Write order

Each propagation phase, snapshot phases and delta phases alike, writes every viewport subscriber
before any full subscriber. `forEachInParallel` splits the phase's targets with
`isFullSubscription`, which counts a subscription as full when the subscription has no viewport, has
a pending change to a full subscription, or is a growing full subscription. The producer then runs
two `invokeParallel` calls on the propagation scheduler: the viewport targets', then the full
targets'. Groups of identical stable full subscribers (see `shared-subscriber-writes.md`) are full
targets, and the largest group still starts first among the full targets.

A viewport subscriber's write is small and usually feeds a UI that someone is watching, while a full
subscriber's write grows with the table, so a phase's full writes never delay the phase's viewport
updates. Each write handles failures of its own subscribers. A failure that no viewport write
handles ends the phase before any full write starts.

## Guarantees

**A viewport request is served first, a budget at a time.** Every round reserves up to `B` of a
viewport request's remaining positions, whatever the other viewport requests and the growing full
subscriptions need, and writes the rows before any full subscriber. Every round gives the request
at least `min(B, remaining)` of the request's positions, whether below or past the end of the
table, and more when other requests reserved positions the request needs. So a viewport of at most
`B` positions arrives in the round that picks up the request, and a larger viewport of `N`
positions arrives within `⌈N / B⌉` rounds, where `B` is the smallest budget over those
rounds, however the table changes.

**A round's snapshot is bounded.** A round with `K` viewport requests snapshots at most `K × B` rows
for the viewport requests, plus at most `L = max(0, B − V)` more rows for growing full
subscriptions, where `V` is the positions below `T` the viewport requests reserved. Only the
viewport requests together can exceed `B`. That bound holds however much the table grows between
planning and the snapshot.

**Every round makes progress.** `B` is at least 1 row, so a round with any growing subscription,
viewport or full, snapshots rows and the cell budget keeps being tuned. The snapshot itself falls
back to a locked snapshot after `ConstructSnapshot`'s concurrent attempts run out, so every round
ends.

**A full subscription completes in bounded rounds, whatever the growth rate.** The bound below holds
while every growing full subscription grows in the same direction, the viewport requests leave a
budget `L > 0`, and the table does not shrink below its size at the subscription's first snapshot.
After a full subscription's first snapshot, the subscription's remaining set holds only positions
below the table size at that snapshot, and the set only shrinks. Each round reserves up to `L`
positions that the full subscription nearest completion still needs, and every full subscription in
that direction that needs a reserved position receives the position that round. Every later round
then plans with a table size at least the first snapshot's, so every remaining position can be
reserved. A full subscription with `R` positions left after the first snapshot therefore completes
within `⌈R / L⌉` more rounds, `⌈R / L⌉ + 1` counting the round of the first snapshot, where `L` is
the smallest budget the viewport requests leave over those rounds.

**A full subscription never waits for a later full subscription in the same direction.** A full
subscription that started later in the same direction needs every position the earlier subscription
needs and sorts after the earlier subscription, so the earlier subscription completes on the earlier
subscription's own remaining positions.

**Viewport writes come first.** No full subscriber's write in a phase starts before every viewport
subscriber's write in the phase has finished.

**What is not guaranteed:**

- A viewport request that arrives while a propagation job is running waits for that job, including
  the job's full-subscriber writes, before the next round serves the request.
- Growing full subscriptions gain no rows in a round where the viewport requests take the whole
  budget. Viewport requests in every round stall full growth for as long as the requests continue.
- Forward and reverse full subscriptions do not share reservations. A reservation serves only the
  subscriptions in the reserving subscription's direction, and the budget goes to the subscription
  nearest completion in either direction. A full subscription can therefore wait for
  opposite-direction full subscriptions nearer completion, including ones that started later, and
  the completion bound above does not apply.
- A table that shrinks can delay a full subscription. A round reserves only remaining positions
  below the table size when the round is planned, and the snapshot moves into the viewport only
  remaining positions at or past the table size when the snapshot is taken. If the table is smaller
  than the subscription's first remaining position when a round is planned, but has grown back by
  the snapshot, the round gives the subscription nothing. A shrink below that position that lasts
  through a snapshot completes the subscription instead, because every remaining position then lies
  past the end of the table. Only a table that is below that position at every planning and grown
  back at every snapshot stalls the subscription indefinitely, which would require an adversarial
  sequence of table sizes.

## Trade-offs

- **Large viewports arrive over several rounds.** A viewport of more than `B` positions shows the
  user a partial view until the viewport's last round. A viewport that backs a UI holds the rows of
  one screen, far fewer than `B`, so a viewport larger than `B` is unusual. The cap protects the
  update graph from such a viewport and is not expected to split the viewports of normal use.
- **Viewport requests together exceed the budget.** Several viewport requests in one round snapshot
  up to `B` rows each. On a ticking table, that snapshot is more likely to fall back to the update
  graph's lock, and stops every table on the update graph from ticking for longer.
- **Snapshot messages.** A growing full subscription carries a viewport ending at
  `Long.MAX_VALUE - 1`. Clients must treat the viewport as a set of positions, never as a count, and
  detect completion as a `null` viewport; the Java, JS and C++ clients do. Clients receive a viewport
  request's rows as one snapshot message per round, and receive rows appended while a full
  subscription grows as updates, with the rows' data.
- **Delta recording.** While a full subscription grows, the deltas record the data of appended rows
  for the subscription. The work is the same work a stable full subscription causes, adds nothing
  when a stable full subscription already exists, and is less than snapshotting those rows later.
- **Full writes wait for viewport writes.** A full subscriber's update is delayed by the time the
  phase's viewport writes take.

## Decisions recorded

| Decision | Why |
| --- | --- |
| Schedule the propagation job immediately for a viewport request | A user is waiting on the rows; the update interval paces deltas, not requests |
| Give each viewport request up to `B` rows per round, ahead of full subscriptions | A viewport usually backs a UI, and a viewport of a usual size arrives in one round; a cap per request bounds a round's snapshot at `K × B` viewport rows, where an uncapped request could snapshot most of a large table at once |
| A viewport request's positions past `T` count against the request's own cap, not against `B` | Positions at or past `T` hold no rows at planning, so charging those positions would starve full subscriptions for no work; counting those positions against the cap keeps the request's rows within `B` however many rows land there before the snapshot, and lets a viewport of at most `B` positions arrive in one round |
| Full subscriptions reserve only positions below `T` | Keeps a round's full-subscription rows within the budget however much the table grows before the snapshot |
| Past-end positions join a growing full subscription's viewport at the snapshot | Turns rows appended later into deltas, so the remaining set only shrinks and completion does not depend on the table's growth |
| Sort growing full subscriptions by remaining positions every round | The nearest-complete subscription's reservation serves every full subscription, whatever order the producer holds the subscriptions in |
| A row budget of at least 1 | A zero budget snapshots nothing, so the cell budget, tuned only after a snapshot with rows, never recovers |
| Viewport writes before full writes, in every phase | Small, latency-sensitive writes go first; one split in `forEachInParallel` covers per-subscriber writes, groups and snapshot writes alike |

## Open questions

- **A viewport request behind a running job.** A request that arrives while a round is snapshotting
  or writing for full subscriptions waits for that round to finish. Serving requests in a job of
  their own would need the two jobs to agree on the producer's snapshot and delta state. Not
  planned.
- **Viewport requests in every round.** Requests in every round can leave growing full
  subscriptions no budget. A floor for full subscriptions would bound full growth at the cost of
  viewport latency. Not planned.
- **Many viewport requests at once.** Each viewport request takes up to `B` rows, so a round with
  many requests snapshots many budgets of rows. A cap on the viewport requests together would bound
  the round at the cost of viewport latency. Not planned.

## Tests

In `server/src/test/java/io/deephaven/server/barrage/`. Each test that waits for growth bounds the
number of rounds with a snapshot hook that fails the test, so a regression fails instead of hanging.
The tests size the tables from `BarrageUtil.MIN_SNAPSHOT_CELL_COUNT`, the smallest budget any round
can have, so the tests span several rounds under any snapshot budget. The tests are in
`BarrageMessageSubscriptionRoundTripTestBase` unless the table names another class.

| Guarantee | Test |
| --- | --- |
| Each viewport request takes up to a budget per round | `testViewportLargerThanBudgetArrivesOverSeveralRounds` |
| A viewport of at most `B` positions arrives in one round, however the table grows | `testViewportPastTheEndArrivesInOneRoundWhileTheTableGrows` |
| Full subscriptions get only what viewport requests leave | `testViewportLargerThanBudgetLeavesFullSubscriptionsNothing`, `testFullSubscriptionsGetTheBudgetViewportsLeave` |
| A late full subscription shares the budget | `testLateFullSubscriptionSharesGrowthBudget` |
| The full-subscription rows stay within the budget as the table grows | `testGrowthRoundStaysWithinBudgetWhenTableGrows` |
| The row budget is never zero | `testSubscriptionWiderThanCellBudgetGrows` |
| Completion whatever the growth rate | `testFullSubscriptionCompletesWhenGrowthExceedsBudget` |
| Nearest completion grows first, after a removal | `testNearestCompleteFullSubscriptionGrowsFirst` |
| No waiting for a later full subscription | `testFullSubscriptionCompletesWithoutWaitingForLaterOnes` |
| A reverse full subscription completes as appended, inserted and removed rows cross the boundary | `testReverseFullSubscriptionCompletesAsRowsCrossTheBoundary` |
| Viewport writes come first | `BarrageMessageParallelPropagationTest.testViewportSubscribersAreWrittenFirst` |

Two client tests cover the same behavior from the client side:

- `cpp-client/deephaven/tests/src/growing_subscription_test.cc` checks that rows appended while a
  full subscription's snapshot is taken arrive in one update with the rows' data.
- `csharp/client/Dh_NetClientTests/GrowingSubscriptionTest.cs` subscribes to tables whose initial
  snapshot the server delivers in several rounds, with a delta arriving in between, and checks that
  the whole table arrives intact.
