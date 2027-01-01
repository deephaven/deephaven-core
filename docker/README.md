# docker

## docker-server-slim

The `docker-server-slim` project produces the image `dh.invalid/deephaven/server-slim-netty:local-build`.

## docker-server

The `docker-server` project produces the images:
* `dh.invalid/deephaven/server-netty:local-build`

When the `server-base` registry image is updated, the requirements.txt files
(`docker/server/src/main/server-netty/requirements.txt` and `docker/server-jetty/src/main/server-jetty/requirements.txt`)
need to be regenerated from the new image. [update-requirements.sh](registry/scripts/update-requirements.sh) does this
(after running `pullImage bumpImage` for _every_ registry image); to regenerate them for just the pinned `server-base`
image:

```shell
docker run --rm "$(./gradlew -q docker-server-base:showImageId)" \
  pip freeze --exclude wheel --exclude setuptools \
  | tee docker/server-jetty/src/main/server-jetty/requirements.txt docker/server/src/main/server-netty/requirements.txt
```

`pip freeze` drops hand-maintained environment markers; see [Hand-maintained content](#hand-maintained-content).

## runtime-base

The `docker-runtime-base` project produces the image `dh.invalid/deephaven/runtime-base:local-build`.

## Docker Registry

In an effort to use human-friendly names that express intent, and the desire to have more reproducible builds, the
docker registry contains an explicit mapping from human-friendly docker image names to docker repository digest IDs for
external images that the build depends on.

The [registry](registry/) contains a list of folders where each folder represents an external image that the build
depends on. Each folder is automatically registered as a gradle project with the name `docker-<folderName>`.

Each registry project will contain a `gradle.properties` file, and expresses the mapping via the properties
`deephaven.registry.imageName` (the human-friendly docker image name) and `deephaven.registry.imageId`
(the docker repository digest ID).

To see all of the build-relevant tasks for all docker registries, you may run:

```shell
./gradlew help -q --task tagLocalBuild
```

The `tagLocalBuild` tasks are meant to be depended on via `Docker.registryTask` or `Docker.registryFiles`.

To see all of the docker registry tasks associated with a specific project, you may run:

```shell
./gradlew docker-<folderName>:tasks -q --group "Docker Registry"
```

Note: this set of tasks contains "release management" tasks that aren't meant to be run during the normal build procedure.

### Release Management

The "release management" tasks are meant to aid in keeping the mappings up-to-date. At a minimum, they should be run
at the beginning of a new release cycle; but may be run as often as desired to stay more up-to-date with the repository
versions. Most developers will not need to run these tasks.

To compare the images against the what can be pulled from the repository, the following can be run:

```shell
./gradlew --continue pullImage compareImage
```

When the repository version does not match the source-controlled version, there will be a helpful error message
describing the steps to take to update the versions.

There is a [nightly image check workflow](/.github/workflows/nightly-image-check.yml) that will run and notify when the
repository version and source-controlled versions differ. To silence known out-of-date images from triggering every
workflow run, the `deephaven.registry.ignoreOutOfDate` gradle property may be set to `true`.

When updating an external image, it may be best practice to only update one external image at a time per PR.
This can usually be done automatically via:

```shell
./gradlew docker-<folderName>:bumpImage
```

Group related images when bumping (for example, all of the kafka images together), and keep images that are
consumed in different ways on separate branches / PRs, so a breakage can be attributed to a specific image.

#### Checking the registry without pulling

`docker buildx imagetools inspect` resolves a tag to its multi-arch index digest (the form used in
`deephaven.registry.imageId`) without pulling the image:

```shell
docker buildx imagetools inspect <imageName> --format '{{.Manifest.Digest}}'
```

`--format '{{json .Image}}'` prints each platform's image config (including `Env`), which is often enough to determine
the version behind a floating tag (e.g. `GOLANG_VERSION`, `NODE_VERSION`, `PYTHON_VERSION`). Inspecting an explicit
version tag and comparing digests is another way to correlate a floating tag (`latest`) with a version.

Docker Hub rate-limits anonymous pulls, and counts manifest `GET`s (including `imagetools inspect`) as pulls; a
manifest `HEAD` request does not count. `docker.redpanda.com` is backed by Docker Hub, and shares the limit.

#### Podman

When the Docker API is served by Podman, an image's `RepoDigests` contains both the multi-arch index digest and the
platform-specific manifest digest, prefixed with `docker.io/` for Docker Hub images. In that case `bumpImage` fails with
"multiple digests", and `compareImage` reports every Docker Hub image as out-of-date. Use `imagetools inspect` (above)
and update `deephaven.registry.imageId` by hand with the index digest.

#### Hand-maintained content

`bumpImage` rewrites `gradle.properties` from scratch, keeping only `io.deephaven.project.ProjectType`,
`deephaven.registry.imageName`, and `deephaven.registry.imageId`. After running it, restore (and update) any other
properties and comments it dropped; for example:

* `cp-kafka`, `kafka`, `kafka-native`, `redpanda`, `rustfs`: the `# <version>` that `latest` currently refers to
* `cpp-clients-multi-base`: the reminder to update `cpp-client/build-dependencies.sh`
* `cpp-clients-multi-base`, `manylinux2014_x86_64`, `protoc-base`: the `deephaven.registry.platform=linux/amd64` property;
  dropping it silently changes the platform the image is pulled and built for
* `protoc-base`: the arm64 TODO
* `selenium`: the reminder to keep the version in lockstep with `gradle/libs.versions.toml`

Similarly, `pip freeze` does not reproduce the `platform.machine == 'x86_64'` environment marker on `connectorx` in the
server requirements.txt files. Keep it as long as the arm64 `server-base` image does not include `connectorx`.

#### Image-specific follow-ups and checks

Some images require changes elsewhere when bumped, and each image has a set of tasks that exercise it. Run the
relevant tasks locally before pushing.

| Registry image(s)                         | Follow-up changes                                                                                                                                                    | Tasks that exercise the image                                                                                                                         |
|-------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------|
| `cp-kafka`, `kafka`, `kafka-native`, `redpanda` | Update the `# <version>` comments                                                                                                                              | `:extensions-kafka:testOutOfBand` (`kafka-native` is currently commented out of `kafka_images` in `extensions/kafka/build.gradle`, so it is not exercised) |
| `dotnet`, `dotnet-runtime-8`              |                                                                                                                                                                      | `:csharp-client:testCsharpClient`                                                                                                                     |
| `go`                                      |                                                                                                                                                                      | `:go:testGoClient`                                                                                                                                    |
| `node`                                    | `proto/raw-js-openapi` pins the exact node / npm versions in `package.json` and `package-lock.json` `engines`, with `engine-strict=true`; update them to match the image | `:proto:raw-js-openapi:webpackSources`, `:web-client-api:types:typedoc`, `:web-client-ui:ui`                                                          |
| `python`                                  |                                                                                                                                                                      | `:py-server:buildWheel`, `:py-client:buildWheel`, `:py-embedded-server:buildWheel`, `:py-client:testPyClient` |
| `protoc-base`                             | Generated code may change; regenerate the checked-in code with `:py-client:updateProtobuf` and `:go:updateProtobuf`. Raise the `grpcio` and `protobuf` minimums in `py/client/setup.py` to the versions it was generated with                                                  | `:go:compareProtobuf`, `:py-client:compareProtobuf`, `:py-client:testPyClient`                                                                        |
| `cpp-clients-multi-base`                  | Sync `cpp-client/build-dependencies.sh` with `/opt/deephaven/build-dependencies.sh` from the image                                                                   | `:cpp-client:testCppClient`                                                                                                                           |
| `manylinux2014_x86_64`                    |                                                                                                                                                                      | `:py-client-ticking:syncWheels` (builds the wheels for every python version), `:py-client-ticking:testCPythonClientTicking-3.12-fedora` |
| `fedora`                                  |                                                                                                                                                                      | `:py-client-ticking:testCPythonClientTicking-<version>-fedora`, for `<version>` in 3.10 - 3.13                                                        |
| `ubi-minimal`                             |                                                                                                                                                                      | `:py-client-ticking:testCPythonClientTicking-3.11-ubi-minimal`, `:py-client-ticking:testCPythonClientTicking-3.13-ubi-minimal`                      |
| `server-base`                             | Regenerate the server requirements.txt files (see [docker-server](#docker-server))                                                                                  | `:Integrations:test-py-deephaven`, `:py-embedded-server:testEmbeddedServer`, `:py-client:testPyClient`, `:docker-server:buildDocker-server-netty`, `:docker-runtime-base:buildDocker` |
| `slim-base`                               |                                                                                                                                                                      | `:docker-server-slim:buildDocker-server-slim`                                                                                                         |
| `selenium`                                | Keep in lockstep with `selenium` in `gradle/libs.versions.toml`                                                                                                      | `:web-client-api:gwtIntegrationTest`                                                                                                                  |
| `rustfs`                                  | Update the `# <version>` comment                                                                                                                                     | `:extensions-s3:testOutOfBand`, `:extensions-parquet-table:testOutOfBand`, `:extensions-iceberg-s3:testOutOfBand`                                     |

Prefer the targeted `testCPythonClientTicking-*` tasks above over `:py-client-ticking:testPyClientTicking`, which also runs
`testCPythonClientTicking-3.13-ubi-minimal`; that task fails independently of any image bump (the pinned ubi8 image has no
`python3.13` package). `check` only runs the fedora 3.12 variant.

Docker tasks that copy files out of a container (for example `buildWheel`, `generateProtobuf`, `typedoc`, `ui`, and the
client test tasks) are split into `*MakeImage` and `*Run` steps; image-build tasks (such as `buildDocker-*`) are not.
When only a base image has changed, the `*Run` step may be considered up-to-date even though `*MakeImage` rebuilt the
image; pass `--rerun` to the `*Run` task (for example, `./gradlew :py-server:buildWheelRun --rerun`) to make sure the
new image is actually exercised.

### Caveats

When updating versions (either just the digest, or the human-friendly name and the digest), the developer should do
their due-diligence to understand what has changed, and to read the release notes, even when everything in CI passes.

The "release management" tasks, even though run automatically, aren't a fool-proof solution to keeping up-to-date. It
will still be up to the developers to manage the human-friendly names; and to choose an appropriately scoped
human-friendly names. Most docker library images follow the pattern where they publish against `<name>:<major>`,
`<name>:<major>.<minor>`, and `<name>:<major>.<minor>.<patch>`; or some variant on `<name>:latest`. When specifying the
full semver for example, the automatically checks may never trigger if the publisher treats them as "immutable". An
example of this is envoy - they publish "immutable", full semver tags without providing partial semver tags. Ie, they
publish `envoyproxy/envoy:v1.21.1` but not `envoyproxy/envoy:v1.21`, meaning it's on the developers to manually update
the mapping details when necessary.
