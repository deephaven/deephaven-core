---
name: deephaven-core-research
description: >
  Research the deephaven-core (Community) codebase to understand implementations, architecture, and feature behavior. **Use this skill when:** someone asks how a feature works, where code lives, why something was implemented a certain way, how to trace data flow, wants to understand the UpdateGraph/table update model, asks about module architecture, needs to find the entry point for a feature, wants to understand gRPC service handlers, asks about engine internals, or needs SME-level understanding of any deephaven-core component. Also use when debugging behavior, preparing to modify code, or writing documentation that requires deep code understanding. **Do NOT use for:** deephaven-ent/Enterprise code (use deephaven-enterprise-research), doc style review (use deephaven-writing-style), or doc accuracy checking (use deephaven-core-accuracy-check).
allowed-tools: Read, Grep, Glob, Bash(git log *), Bash(git blame *), Bash(git show *)
---

Perform deep research on the Core codebase to develop SME-level understanding.

## 1. Clarify and plan

If the research goal isn't already clear from the request, ask what the user wants to research. Classify the goal and plan your approach:

| Research type | Focus areas | Depth target |
|--------------|-------------|--------------|
| **Implementation lookup** | Steps 2-4, then 6 | Find the code, understand its contract and behavior |
| **Architecture question** | Steps 2-3, then 5 | Map module boundaries, dependencies, and extension points |
| **Feature trace** | Steps 2-4 in sequence | Follow data/control flow end-to-end, understand each layer |
| **Historical context** | Steps 2-3, then 7 | Understand why code exists and how it evolved |

## 2. Build conceptual understanding first

Before diving into code, understand WHAT you're researching:

1. **Search for documentation.** Look for README files, package-info.java, or Javadoc in the relevant module.
2. **Identify the core abstractions.** What are the key interfaces and classes? What problem do they solve?
3. **Understand the domain vocabulary.** Key terms in Core:
   - **UpdateGraph** — orchestrates live table updates, manages dependency tracking and notification ordering
   - **TableUpdateListener** — reactive mechanism for propagating live table updates downstream (see `engine/api/`)
   - **RowSet** — efficient representation of row keys; tracks which rows exist in a table
   - **ColumnSource** — provides typed access to column data; the fundamental data access abstraction
   - **ScriptSession** — manages user script execution in Python or Groovy
   - **Barrage** — streaming protocol for efficient table data transfer between client and server

4. **Read the interfaces before implementations.** Interfaces define contracts; implementations are details.

## 3. Search strategically

Start broad, then narrow. Iterate until you find the right code.

**Broad search first (Glob for filenames, Grep for content):**
```
Glob pattern="**/*UpdateListener*.java"
Grep pattern="notifyChanges|propagate.*update" path="engine/" -i
```

**Exact symbol search when you know names:**
```
Grep pattern="TableUpdateListener" output_mode="files_with_matches"
Grep pattern="implements UpdateGraph"
```

**If search returns nothing useful:**
- Try synonyms or related terms
- Search for error messages or log strings
- Check the Quick Reference table in the appendix for module entry points
- Ask the user for more context

**If search returns too much:**
- Add class/method name constraints
- Filter by module path
- Look for test files first (they show expected usage)

## 4. Trace code systematically

**For each significant class/method, understand:**
1. **Contract** — What does it promise? Read the interface and Javadoc.
2. **Callers** — Who uses this? Search for the method name.
3. **Callees** — What does it depend on? Read the implementation.
4. **Tests** — What behavior is expected? Check `*Test.java` files.
5. **Configuration** — Is behavior configurable? Look for `*Configuration.java` or properties.

**Key file types to examine:**
- **Interfaces** — define contracts and extension points
- **`*Configuration.java`** — configuration schemas and defaults
- **`*Service.java`, `*Handler.java`** — core business logic
- **`*Test.java`** — expected behavior and edge cases
- **`*.gradle`** — module dependencies

**When to go deeper:**
- The code references unfamiliar classes → trace those too.
- The behavior seems configurable → find where config is loaded.
- The code delegates to another module → follow the delegation.

**When to stop:**
- You've reached well-understood infrastructure (logging, basic collections).
- You've found the authoritative implementation (not just a wrapper).
- You can explain the behavior without hand-waving.

## 5. Map architecture

For architecture questions, build a mental model:

1. **Module boundaries** — What does each module own? Check `*.gradle` for dependencies.
2. **Extension points** — Where can behavior be customized? Look for interfaces with multiple implementations.
3. **Data flow** — How does data move between modules?
4. **Configuration flow** — Where are settings defined, stored, and consumed?

**Common architectural patterns:**
```
Configuration flow:
props/**/*.prop files or environment → Configuration/ utilities → Runtime component

gRPC service flow:
proto/proto-backplane-grpc/*.proto → generated Java → server/src/.../server/**/*ServiceGrpcImpl.java → java-client/ or py/client/

Table update flow:
Source data change → UpdateGraph cycle → TableUpdateListener.onUpdate → Downstream table update → Barrage → UI refresh
```

## 6. Trace features end-to-end

For feature traces, follow data/control through all layers:

1. **Entry point** — gRPC service (`server/`), UI action (`web/`), or Python/Groovy API (`py/`)
2. **Service layer** — `*ServiceGrpcImpl.java` in `server/src/main/java/io/deephaven/server/**/` (nested, e.g. `table/ops/TableServiceGrpcImpl.java`, `table/inputtables/InputTableServiceGrpcImpl.java`)
3. **Domain logic** — Core classes in `engine/table/` or `extensions/`
4. **Data access** — `ColumnSource` in `engine/api/`, `RowSet` in `engine/rowset/`

**Example trace (client executes a table operation via gRPC):**
```
User calls table.where("Price > 100") in py/client/pydeephaven
  → Client sends gRPC request to server
  → server/src/.../table/ops/TableServiceGrpcImpl receives request, returns an ExportedTableCreationResponse (a result_id TableReference plus success/error/schema/staticness/size metadata, not itself a ticket) — no row data yet
  → engine/table/impl/QueryTable.where() evaluates WhereFilter against ColumnSource data
  → If the source or filters are refreshing, a WhereListener is created and the result table is registered with UpdateGraph for live updates; a fully static where() has no listener
  → Client fetches row data separately via an Arrow Flight DoGet against the ticket (e.g. session.flight_service.do_get_table); this pydeephaven path is a plain Flight fetch, not Barrage — the web client's createSubscription, by contrast, does use Barrage even for a one-time atomic snapshot of a static table
```

**Iterate until you can explain:**
- What triggers this feature?
- What data flows through it?
- What can go wrong? (check error handling)
- How is it configured?

## 7. Research history when needed

For historical context or debugging:

// turbo
```bash
git log --oneline -n 20 -- {path}
```

// turbo
```bash
git blame {file} | head -50
```

// turbo
```bash
git log -S "{symbol}" --oneline -n 10
```

**Useful patterns:**
- `git log --grep="fix" -- {file}` — find bug fixes
- `git log --grep="{feature}" --oneline` — feature history
- `git show {commit}` — understand a specific change

**What to look for:**
- Why was this code added? (commit message)
- What problem did it solve? (linked issues)
- Has it been refactored? (multiple significant commits)

## 8. Validate your understanding

Before reporting, verify your mental model:

1. **Can you explain it simply?** If not, you don't understand it yet.
2. **Do the tests confirm your understanding?** Read test cases for expected behavior.
3. **Are there edge cases you haven't considered?** Check error handling paths.
4. **Would your explanation survive code review?** Be precise, not hand-wavy.

## 9. Synthesize findings

Report comprehensively:

- **Summary** — Concise answer to the research question. Lead with the insight.
- **Key files** — List with `@path:line` format. Prioritize by importance.
- **Call chain** — For feature traces, document the complete flow.
- **Architecture diagram** — For architecture questions, describe module relationships.
- **Conceptual model** — Explain the abstractions and how they relate.
- **Gaps** — What couldn't be determined? What needs SME input?
- **Related areas** — What connected code might be worth exploring next?

**Quality bar:** Could someone unfamiliar with the codebase read your synthesis and understand the feature/architecture well enough to modify it?

---

# Appendix: Module Reference

## Quick reference

| Research goal | Start here |
|--------------|-------------|
| Table operations | `engine/table/src/main/java/io/deephaven/engine/table/impl/` |
| Table API/interfaces | `engine/api/src/main/java/io/deephaven/engine/table/` |
| Live updates | `engine/updategraph/src/main/java/io/deephaven/engine/updategraph/` |
| Row/column data | `engine/chunk/`, `engine/rowset/`, `engine/vector/` |
| Liveness/ref counting | `engine/updategraph/src/main/java/io/deephaven/engine/liveness/` |
| Query syntax tree | `qst/` (immutable, declarative query representation) |
| Fluent table API | `table-api/` (provider-agnostic `TableOperations`) |
| SQL front-end | `engine/sql/`, `sql/` |
| Server/gRPC | `server/src/main/java/io/deephaven/server/` |
| gRPC definitions | `proto/proto-backplane-grpc/` |
| Server plugins | `plugin/` (object types, figures, hierarchical tables) |
| Web UI | `web/client-ui/`, `web/client-api/` |
| Python integration | `py/server/`, `Integrations/` |
| C++ client | `cpp-client/` (see `cpp-client/DESIGN.md`) |
| R client | `R/` (see `R/DESIGN.md`) |
| Data connectors | `extensions/` (parquet, kafka, iceberg, s3, csv, jdbc, json, arrow, etc.) |
| Authentication | `authentication/`, `proto/proto-backplane-grpc-auth/`, `authorization-codegen/` |
| Configuration | `Configuration/`, `props/` |
| Engine dev guidance | `.github/instructions/query-engine.instructions.md` |
| gRPC dev guidance | `.github/instructions/grpc-services.instructions.md` |

## Module layouts

- **Top-level**: `{module-name}/build.gradle` (e.g., `server/build.gradle`)
- **Nested**: `{parent}/{sub-module}/build.gradle`
  - `engine/` — core table engine modules
  - `extensions/` — data format and connector modules
  - `server/` — gRPC server modules
  - `web/` — web client modules
  - `py/` — Python integration modules

## Engine modules

### engine/api/ — Table interfaces and contracts
- **Entry points**: `engine/api/src/main/java/io/deephaven/engine/table/`
- **Key classes**: `Table`, `TableDefinition`, `ColumnSource`, `TableUpdateListener`, `TableUpdate` (see `engine/rowset/` below for `RowSet`)

### engine/table/ — Table implementations
- **Entry points**: `engine/table/src/main/java/io/deephaven/engine/table/impl/`
- **Key classes**: `QueryTable`, `BaseTable`, `WhereListener`, `SelectColumn`, `ColumnSource` implementations
- **Subpackages**: `select/`, `sources/`, `join/`, `by/`, `sort/`

### engine/updategraph/ — Live update orchestration
- **Entry points**: `engine/updategraph/src/main/java/io/deephaven/engine/updategraph/`
- **Key classes**: `UpdateGraph`, `NotificationQueue`, `LogicalClock`, `UpdateSourceRegistrar`

### engine/chunk/ — Bulk data access
- **Entry points**: `engine/chunk/src/main/java/io/deephaven/chunk/`
- **Key classes**: `Chunk`, `WritableChunk`, `ChunkType` — efficient bulk data transfer

### engine/rowset/ — Row key management
- **Entry points**: `engine/rowset/src/main/java/io/deephaven/engine/rowset/`
- **Key classes**: `RowSet`, `WritableRowSet`, `RowSetFactory`, `RowSequence`

### io.deephaven.engine.liveness (in engine/updategraph/) — Reference counting and cleanup
- **Entry points**: `engine/updategraph/src/main/java/io/deephaven/engine/liveness/`
- **Key classes**: `LivenessNode`, `LivenessReferent`, `LivenessScope`, plus `ReferenceCounted` (`Util/src/main/java/io/deephaven/util/referencecounting/`)
- **Purpose**: Keeps upstream dependencies alive, ensures timely cleanup

### table-api/ — Provider-agnostic fluent API
- **Entry points**: `table-api/src/main/java/io/deephaven/api/`
- **Key classes**: `TableOperations`, `Filter`, `Selectable`, `SortColumn`
- **Purpose**: Defines fluent table operations independent of implementation

### qst/ — Query syntax tree (immutable, declarative query representation)
- **Entry points**: `qst/src/main/java/io/deephaven/qst/`
- **Key classes**: `TableSpec`, `TableCreator`
- **Purpose**: A `TableSpec` can be replayed against a fluent `TableCreator` backend; this
  decouples query construction from execution. (A proper serialization format for `TableSpec`
  is future work — see `ParentsVisitor`.)

### engine/sql/ and sql/ — SQL front-end
- **Entry points**: `engine/sql/src/main/java/io/deephaven/engine/sql/`, `sql/src/main/java/io/deephaven/sql/`
- **Purpose**: SQL query parsing and execution over the table engine

## Server modules

### server/ — gRPC server implementation
- **Entry points**: `server/src/main/java/io/deephaven/server/`
- **Key classes**: `*ServiceGrpcImpl` (TableServiceGrpcImpl, SessionServiceGrpcImpl, etc.)
- **Subpackages**: `session/`, `table/`, `arrow/`, `barrage/`

### proto/proto-backplane-grpc/ — gRPC protocol definitions
- **Entry points**: `proto/proto-backplane-grpc/src/main/proto/deephaven_core/proto/`
- `.proto` files define all client-server communication

### plugin/ — Server-side plugin system
- **Entry points**: `plugin/src/main/java/io/deephaven/plugin/` (core `Plugin`/`Registration` and the
  `type.ObjectType` API); the figure, hierarchical-table, and partitioned-table plugins are separate
  submodules: `plugin/figure/`, `plugin/hierarchicaltable/`, `plugin/partitionedtable/`
- **Key classes**: `Plugin`, `ObjectType` (core); `FigureWidgetTypePlugin` (`plugin/figure/`);
  `HierarchicalTableTypePlugin` (`plugin/hierarchicaltable/`)
- **Uses Dagger**: See `plugin/dagger/` for DI wiring

## Extensions

### extensions/parquet/ — Parquet file support
- **Entry points**: `extensions/parquet/table/src/main/java/io/deephaven/parquet/table/`
- **Key classes**: `ParquetTools`, `ParquetTableWriter`

### extensions/kafka/ — Kafka streaming
- **Entry points**: `extensions/kafka/src/main/java/io/deephaven/kafka/`
- **Key classes**: `KafkaTools`, `KafkaStreamPublisher` (in `ingest/` subpackage)

### extensions/iceberg/ — Iceberg table support
- **Entry points**: `extensions/iceberg/src/main/java/io/deephaven/iceberg/`

### extensions/barrage/ — Streaming protocol
- **Entry points**: `extensions/barrage/src/main/java/io/deephaven/extensions/barrage/`
- **Key classes**: `BarrageMessageWriter`, `BarrageOptions`, `BarrageSubscriptionOptions`

### extensions/arrow/ — Arrow integration
- **Entry points**: `extensions/arrow/src/main/java/io/deephaven/extensions/arrow/`

### extensions/flight-sql/ — Flight SQL support
- **Entry points**: `extensions/flight-sql/src/main/java/io/deephaven/server/flightsql/`

### extensions/s3/ — S3 connector
- **Entry points**: `extensions/s3/src/main/java/io/deephaven/extensions/s3/`

### extensions/csv/ — CSV support
- **Entry points**: `extensions/csv/src/main/java/io/deephaven/csv/`

### extensions/json/ — JSON support
- **Entry points**: `extensions/json/src/main/java/io/deephaven/json/`

### extensions/jdbc/ — JDBC connector
- **Entry points**: `extensions/jdbc/src/main/java/io/deephaven/jdbc/`

## Web and clients

### web/client-api/ — GWT JavaScript API
- **Entry points**: `web/client-api/src/main/java/io/deephaven/web/client/api/`
- **Key classes**: `JsTable`, `CoreClient`, `WorkerConnection`

### web/client-ui/ — React IDE (links to external repo)
- Points to `deephaven/web-client-ui` repository

### java-client/ — Java client SDK
- **Entry points**: `java-client/session/src/main/java/io/deephaven/client/`
- **Key classes**: `Session`, `TableHandle`, `FlightSession`

### py/client/ — Python client (pydeephaven)
- **Entry points**: `py/client/pydeephaven/`

### py/server/ — Python server integration (deephaven package)
- **Entry points**: `py/server/deephaven/`
- **Key modules**: `table.py`, `dtypes.py`, `time.py`, `plot/`

### cpp-client/ — C++ client
- **Entry points**: `cpp-client/deephaven/dhcore/` (data model, ticking state machine), `cpp-client/deephaven/dhclient/` (user API)
- **Key docs**: `cpp-client/DESIGN.md` (architecture, per-file summaries), `cpp-client/BUILDING.md`
- **Note**: Also substrate for R client (`R/rdeephaven` via Rcpp) and `py/client-ticking` (via Cython)

### R/ — R client (rdeephaven)
- **Entry points**: `R/rdeephaven/`
- **Key docs**: `R/DESIGN.md`, `R/rdeephaven/BUILDING.md`
- **Architecture**: R6 classes → Rcpp module → C++ client

## Infrastructure

### Configuration/ — Configuration utilities
- **Entry points**: `Configuration/src/main/java/io/deephaven/configuration/`

### authentication/ — Authentication handlers
- **Entry points**: `authentication/src/main/java/io/deephaven/auth/`
- **Example providers**: `authentication/example-providers/`

### proto/proto-backplane-grpc-auth/ — Authorization framework
- **Entry points**: `proto/proto-backplane-grpc-auth/src/main/java/io/deephaven/auth/ServiceAuthWiring.java`; the per-service wiring in `io.deephaven.auth.codegen.impl` is generated at build time by `authorization-codegen/`

## Specialized modules

### Plot/ — Charting
- **Entry points**: `Plot/src/main/java/io/deephaven/plot/`
- **Key classes**: `Figure`, `Axes`, `Series`

### Integrations/ — Python integration
- **Entry points**: `Integrations/src/main/java/io/deephaven/integrations/`
- **Subpackages**: `python/` (no `groovy/` subpackage — Groovy session support lives in `engine/table/src/main/java/io/deephaven/engine/util/GroovyDeephavenSession.java` and the server console wiring under `server/src/main/java/io/deephaven/server/console/groovy/`)

### ModelFarm/ — Model execution
- **Entry points**: `ModelFarm/src/main/java/io/deephaven/modelfarm/`

## Common patterns

**Configuration flow:**
```
props/**/*.prop or environment → Configuration/ → Runtime component
```

**gRPC service flow:**
```
proto/proto-backplane-grpc/*.proto → generated Java → server/src/.../server/**/*ServiceGrpcImpl.java → java-client/ or py/client/
```

**Table update flow:**
```
PeriodicUpdateGraph's refresh thread runs cycles continuously on its own timer (or, for an EventDrivenUpdateGraph, an explicit UpdateGraph.requestRefresh call triggers one) → Any source changes pending by that cycle are processed → Notification cycle → TableUpdateListener.onUpdate → Downstream tables → Barrage (if a subscription is active) → Client
```
