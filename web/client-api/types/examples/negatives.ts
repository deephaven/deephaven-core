// Not examples to follow: this file is a test of the type definitions, and every line in it is wrong on purpose.
// The build type-checks it and never runs it. Each line marked @ts-expect-error must fail to compile, so the build
// fails if the types start accepting it; the lines in acceptedButWrong compile but fail at runtime. Each case says
// where the right way is shown, in pending-object.ts or the guides.
import { dh } from "@deephaven/jsapi-types";
declare const session: dh.IdeSession;

async function negatives() {
    // A fresh pending table for each line: one used again after an await would be used too late
    const t = () => session.timeTable(1e9);
    // Expected to be rejected: direction is "ASC" | "DESC"; reversing is reverse(), not a direction.
    // Instead, see Sorting in guides/table-operations.md.
    // @ts-expect-error
    await t().sort([{ column: "X", direction: "DOWN" }]);
    // @ts-expect-error
    await t().sort([{ column: "X", direction: "REVERSE" }]);
    // Expected to be rejected: not a sort at all
    // @ts-expect-error
    await t().sort([{ banana: 1 }]);
    // Expected to be rejected: unknown aggregation discriminant.
    // Instead, see Aggregations in guides/table-operations.md.
    // @ts-expect-error
    await t().aggBy({ aggregations: [{ type: "Summ" }] });
    // Expected to be rejected: unknown update-by spec. Instead, see Update-by in guides/table-operations.md.
    // @ts-expect-error
    await t().updateBy({ operations: [{ spec: { type: "Nope" }, matchPairs: [] }] });
    // Expected to be rejected: where with a string. Instead, see guides/filters.md.
    // @ts-expect-error
    await t().where(["X > 2"]);
}

declare const def: dh.ide.VariableDescriptor;

async function wrongCasts() {
    // Expected to be rejected: a bare PendingTable is PendingTable<ResolvedTable>, but a fetched table is a
    // PendingTable<Table>. Instead, narrow with PendingTable<Table> or a property test, as cases 4 and 6 in
    // pending-object.ts do.
    // @ts-expect-error
    session.getObject(def) as dh.PendingTable;
    // Expected to be rejected: the other direction, an operation's result as a PendingTable<Table>. Instead, leave it
    // uncast: an operation already returns a PendingTable<ResolvedTable>.
    // @ts-expect-error
    session.timeTable(1e9).update(["X = i"]) as dh.PendingTable<dh.Table>;
}

// Accepted by the types, wrong at runtime. Each line type-checks; the comment says what goes wrong.
async function acceptedButWrong() {
    // Awaiting two pendings one after the other: b was not used in the task that created it, so its await rejects.
    // a's table is never closed, so it leaks; b gives no table, and is released when its response arrives.
    // Instead: const [a, b] = await dh.resolveAll([session.timeTable(1e9), session.timeTable(1e9)]);
    // See Several tables at once in guides/table-operations.md.
    const a = session.timeTable(1e9);
    const b = session.timeTable(1e9);
    await a;
    await b;

    // Awaited and never closed: the table and its server export are held until the session ends.
    // Instead, close it when done, as each example in guides/table-operations.md does.
    const leaked = await session.getTable("t");

    // Resolved and awaited: a pending table produces one table, so the second to take it rejects; here, the await.
    // await p, like Promise.resolve(p), calls then() a microtask later, so p.resolve() wins even when written after it.
    // Instead, take the table once, with either await p or await p.resolve(); see Failures and canceling in
    // guides/table-operations.md.
    const p = session.getTable("t");
    const resolved = p.resolve();
    const table = await p;
}
