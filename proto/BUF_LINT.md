# Buf lint audit of the Deephaven protobufs

Config: [`/buf.yaml`](../buf.yaml) (Buf v2 workspace, `STANDARD` rules). Modules:

- `proto/proto-backplane-grpc/src/main/proto` (11 files, the gRPC/Barrage backplane API)
- `engine/api-proto/src/main/proto` (`table_definition.proto`)

Not linted: third-party/vendored protos (`csharp/.../flight.proto`) and test-only protos under `extensions/*/src/test/proto`.

Run locally: `buf lint` (or `nix shell nixpkgs#buf -c buf lint`).

CI also runs `buf format`: every linted proto must match its output. Fix with `buf format -w`, then regenerate the
committed Go and Python stubs (`./gradlew :py-client:updateProtobuf :go:updateProtobuf`), since `quick` compares them.

## Findings with no exceptions (408 total under `STANDARD`)

| Rule | Count | Disposition |
|---|---:|---|
| `ENUM_VALUE_PREFIX` | 166 | Exception. Fixing renames enum values in every generated client; JSON names change too. |
| `RPC_REQUEST_RESPONSE_UNIQUE` | 68 | Exception. 55 are in `table.proto` (many RPCs share one request or response type); also `AutoComplete*` in `console.proto`, and `object`, `hierarchicaltable` and `partitionedtable`. Splitting types is an API change. |
| `RPC_RESPONSE_STANDARD_NAME` | 65 | Exception. Same cause as `RPC_REQUEST_STANDARD_NAME` (e.g. `FieldsChangeUpdate` returned by `ListFields`). |
| `RPC_REQUEST_STANDARD_NAME` | 37 | Exception. Renaming messages changes generated class names (e.g. `AuthenticationConstantsRequest`). |
| `ENUM_ZERO_VALUE_SUFFIX` | 27 | Exception. Zero values are `NOT_SET_*` etc.; renaming to `_UNSPECIFIED` is wire-compatible but source-breaking. Candidate to fix in new enums. |
| `PACKAGE_VERSION_SUFFIX` | 12 | Exception. Packages (`io.deephaven.proto.backplane.grpc`, ...) are part of the public service names. |
| `PACKAGE_DIRECTORY_MATCH` | 12 | Exception. Directory is `deephaven_core/...`; packages are Java-style. Moving files changes import paths for all clients. |
| `DIRECTORY_SAME_PACKAGE` | 11 | Exception. `console.proto` uses `...backplane.script.grpc`; the rest use `...backplane.grpc`. |
| `PACKAGE_SAME_GO_PACKAGE` | 10 | Exception. Each file has its own `go_package` for the Go client layout. |

Most of the volume is in `table.proto` (198) and `console.proto` (95).

## How the exceptions are scoped

- The four package-layout rules are disabled globally (they would fire on every new file in these packages).
- The five naming rules are ignored per *file* for files that already violate them. Violations in any new `.proto` file fail CI.
  Trade-off: new violations added to an already-exempt file are not caught. If that matters, the next step is to
  fix the cheap ones (`_UNSPECIFIED` zero values for new enums) and drop that file from the list.

## Candidates to actually fix (decision needed)

1. New enums: use `<ENUM>_UNSPECIFIED = 0` and prefixed values. Zero-value renames are wire-compatible.
2. New RPCs: unique request/response types named `<Rpc>Request` / `<Rpc>Response`.

## Breaking change detection

`.github/workflows/buf-lint.yml` also runs `buf breaking` (rule set `FILE`, set in `buf.yaml`):

- On a pull request, against the PR's base commit (`pull_request.base.sha`). The checkout is the PR's merge
  commit, so only the PR's own changes are compared.
- On a push to `main` or `rc/v*`, against the commit before the push (`github.event.before`).

It is skipped when a push creates a branch, or when a PR has the `buf skip breaking` label, for intentional breaks.

Rollout: the commit compared against must have a `buf.yaml`, or buf cannot compile it. The PR that adds `buf.yaml`
needs the `buf skip breaking` label, and the first push to `main` after it merges will fail the breaking check once.

Run locally: `buf breaking --against '.git#ref=main' --against-config buf.yaml`.

`--against-config buf.yaml` makes buf read the `main` tree with this checkout's `buf.yaml`. It is required while
`main` has no `buf.yaml`: without it, buf treats the whole repository as one module, cannot resolve the
`deephaven_core/...` imports, and fails with "imported file does not exist". Once `buf.yaml` is on `main` the flag
can be dropped; keep it out if a change moves the module roots, since the old tree must then use its own config.
