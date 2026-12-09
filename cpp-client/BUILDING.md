# Building the C++ client on Ubuntu 22.04 / 24.04 / 26.04

These instructions show how to install and run the Deephaven C++ client, its
dependencies, its unit tests on Linux. If you are looking for Windows instructions,
see the file README-windows.md.

For an index of the C++ client's documentation see [`README.md`](README.md); for how the client is
implemented see [`DESIGN.md`](DESIGN.md).

We have tested these instructions in Ubuntu 22.04, 24.04 and 26.04 with the default
C++ compiler and tool suite (cmake etc), on x86-64. Other architectures such as
arm64 are unvalidated: nothing here deliberately excludes them, but we do not
test them.
We have used the instructions in the past to build
for older Ubuntu versions (20.04) and for some Fedora versions, but we don't regularly test
on them anymore so we do not guarantee they are current for those platforms.

# The easy way: build in Docker via Gradle

If you just need a working C++ client build (e.g. to run the tests, or as a
base for the R client), you don't need to follow the manual instructions
below. From the repository root:

```
./gradlew :cpp-client:cppClient
```

builds the client into a Docker image (`deephaven.localhost/deephaven/cpp-client:local-build`)
on top of a prebuilt dependencies image that is pulled anonymously from
`ghcr.io/deephaven/deephaven-core-cpp-deps`. The dependencies image is
content-addressed: its tag is a hash of `deephaven/vcpkg.json` (which pins
the vcpkg baseline), the custom triplets and `docker/deps.Dockerfile`. CI
publishes it on every push to `main`, so normally no dependency is ever
compiled on your machine. The Gradle task falls back to building the
dependencies locally with vcpkg (slow, but automatic) only when the image
cannot be pulled: because you have modified one of those files and CI has not
published the matching image yet, or because the registry is unreachable.
Once your change lands on `main`, CI publishes the matching image and everyone
else goes back to pulling it.

To run the C++ client unit tests against a Deephaven server, all in Docker:

```
./gradlew :cpp-client:testCppClient
```

The manual instructions below remain useful when you want a native
(non-Docker) build on your host, e.g. for local development against a
debugger.

## Where the logs are

Everything streams to your console live, including the progress of the image
pull; nothing waits silently. If you need to dig after the fact:

* Dependencies build (only happens on a cache miss): the full vcpkg output is
  written to `cpp-client/build/cppDepsImage-build.log` as it happens. It is
  plain text, it survives failures, and its last line is the last thing that
  happened.
* Client compile: streamed live during the build, and the full ninja log is
  kept (plain text) inside the image:
  ```
  docker run --rm deephaven.localhost/deephaven/cpp-client:local-build cat /opt/deephaven/log/ninja-install.log
  ```

## Clearing the caches

Three caches are involved in the Docker/Gradle path, cleared separately:

* The dependencies image itself: `docker rmi <the ghcr.io/...-cpp-deps image>`
  (it will be re-pulled on the next build; find it with `docker images`).
* When you build dependencies locally (i.e. you changed `vcpkg.json` or the
  deps Dockerfile), vcpkg saves each successfully built package in a BuildKit
  cache mount, so a failed or repeated build only rebuilds what changed.
  Entries are keyed by vcpkg's ABI hash, so stale entries are never wrongly
  reused; clear it to reclaim disk or to force a full from-source rebuild:
  ```
  docker builder prune --filter type=exec.cachemount
  ```
  (This clears *all* BuildKit cache mounts on the machine, not just vcpkg's.
  `docker buildx du --verbose` shows what is in the build cache.)
* Docker's ordinary layer cache for the toolchain/R stages of the deps image:
  `docker builder prune` (unfiltered) drops it along with the cache mounts.

The maximally blunt instrument, `docker system prune -a`, clears all of the
above plus every unused image on the machine — effective, but the next build
re-downloads and rebuilds considerably more than necessary.

# Before you build the client

To actually use Deephaven, for example running these examples and unit
tests, you will eventually need to have a server running. If you have
an existing server running Deephaven Core, you should be able to
connect to that. However, if you don't have one, you can follow the
instructions [here](https://deephaven.io/core/docs/getting-started/launch-build/).

Note that although the client is supported on both Linux and Windows,
at this time it's only possible to build a server on Linux. Building a
server on Windows is not currently supported.

You can build and install client libraries, tests, and examples
without having a server installed. However you will eventually need to
connect to a server when you want to run them.

# Building the C++ client on Ubuntu 22.04 / 24.04 / 26.04

1. Start with an Ubuntu 22.04, 24.04 or 26.04 install

2. Get build tools
   ```
   sudo apt update
   sudo apt install curl git g++ cmake make build-essential zlib1g-dev libbz2-dev libssl-dev pkg-config
   ```

   Arrow requires CMake 3.25 or newer. Check what you have:
   ```
   cmake --version
   ```
   Ubuntu 24.04's packaged CMake (3.28) is fine as is. Ubuntu 26.04's (4.2)
   is fine too, except that CMake 4 refuses to configure two of the older
   dependencies unless told to treat them as CMake 3.5 projects; on 26.04,
   set this in the shell you build in (step 5 below inherits it):
   ```
   export CMAKE_POLICY_VERSION_MINIMUM=3.5
   ```
   Ubuntu 22.04's (3.22) is too old: there, install CMake 3.31 from Kitware's
   binary release instead; it goes under `/usr/local`, which takes precedence
   over the packaged one:
   ```
   curl -LO https://github.com/Kitware/CMake/releases/download/v3.31.12/cmake-3.31.12-linux-$(uname -m).sh
   curl -LO https://github.com/Kitware/CMake/releases/download/v3.31.12/cmake-3.31.12-SHA-256.txt
   sha256sum --check --ignore-missing cmake-3.31.12-SHA-256.txt   # must print "OK"
   sudo sh cmake-3.31.12-linux-$(uname -m).sh --skip-license --prefix=/usr/local
   hash -r           # make this shell forget where it last found cmake
   cmake --version   # should now report 3.31.12
   ```

   See the notes at the end of this document if you need the equivalent packages for Fedora.

3. Make a new directory for the Deephaven source code and assign that directory
   to a temporary shell variable. This will make subsequent build steps easier.
   ```
   export DHSRC=$HOME/src/deephaven
   mkdir -p $DHSRC
   cd $DHSRC
   ```

4. Clone deephaven-core sources.
   ```
   cd $DHSRC
   git clone https://github.com/deephaven/deephaven-core.git
   ```

5. Build and install dependencies for the Deephaven C++ client.

   Inside the $DHSRC/deephaven-core/cpp-client directory there is a script called
   `build-dependencies.sh`. This script downloads, builds, and installs the dependent
   libraries (Protobuf, re2, gflags, absl, flatbuffers, c-ares, zlib, gRPC, and Arrow).
   Decide on a directory for the dependencies to live (eg, "$HOME/dhcpp").
   Create that directory and copy the script there. If the directory already exists
   from a previous attempt, you should ensure is clean/empty.

   ```
   export DHCPP=$HOME/dhcpp
   mkdir -p $DHCPP
   cp $DHSRC/deephaven-core/cpp-client/build-dependencies.sh $DHCPP
   ```

   The three main build types of a standard cmake build are supported,
   `Release`, `Debug` and `RelWithDebInfo`.  By default. `build-dependencies.sh`
   creates a `RelWithDebInfo` build.  To create a `Release` build, set the
   environment variable `BUILD_TYPE=Release` (see note 1)

   Edit your local copy of the script if necessary to reflect your selection
   of build tools and build target; Defaults point to Ubuntu system's g++,
   cmake, and a `RelWithDebInfo` build target for cmake.
   Comments in the script will help you identifying customization points.
   Note however that defaults are tested, variations are not;
   any deviation from defaults may require manual modification of other files later,
   when building the C++ client proper.

   Next, run the script:

   ```
   cd $DHCPP
   # Below we save the output of the script to keep a record of the commands ran during the build.
   ./build-dependencies.sh 2>&1 | tee build-dependencies.log
   ```

   The execution of `build-dependencies.sh` will create, on the
   directory it is run, subdirectories `local` and `src` and a file
   `env.sh`.  The `local` directory will contain the installation of
   each dependent library (eg, `local/grpc` would be the location of
   the grpc installation, etc).  The `src` directory is where the
   sources for the libraries will be downloaded, cloned from their
   github repositories.  You can ask `build-dependencies.sh` to remove
   the downloaded sources once the libraries have been built by
   passing to it the `--clean` flag.  The default cmake build target is `RelWithDebInfo`,
   which would make it useful to keep the downloaded sources for
   debug/development purposes.  If `Release` versions are preferred,
   an environment variable `BUILD_TYPE` set to `Release` can be used
   to override the `Debug` default, but note that some libraries change their
   name (eg, `libprotobufd.a` versus `libprotobuf.a`) when compiled for
   a release version, which may conflict with assumptions elsewhere
   and may require manual modifications in other parts of the build
   (if this is your first time building, we suggest you stick with defaults).

   The `env.sh` file contains environment variable definitions in bourne
   shell syntax (compatible with bash) that will indicate to cmake
   the location of the libraries just built, via definition of a suitable
   `CMAKE_PREFIX_PATH`.
   This file is intended to be used by saying `source env.sh` from
   a shell where you plan to build the C++ client.

6. Build and install Deephaven C++ client.  Running `build-dependencies.sh` should have
   created an `env.sh` file that we source below to set relevant environment variables for
   the build.

   ```
   source $DHCPP/env.sh
   cd $DHSRC/deephaven-core/cpp-client/deephaven/
   cmake -S . -B build \
       -DCMAKE_INSTALL_LIBDIR=lib \
       -DCMAKE_CXX_STANDARD=20 \
       -DCMAKE_INSTALL_PREFIX=${DHCPP} \
       -DCMAKE_BUILD_TYPE=RelWithDebInfo \
       -DBUILD_SHARED_LIBS=ON \
     && \
   VERBOSE=1 cmake --build build --target install -- -j$NCPUS
   ```

   If you need `make` to generate detailed output of the commands it is running
   (which may be helpful for debugging the paths being used etc),
   you can set the environment variable `VERBOSE=1`.
   This is true in general of cmake-generated Makefiles.
   It is useful to keep the output of make for later reference
   in case you need to be sure of the exact compiler flags
   that were used to compile the library and its objects.
   You can tweak the last command above as

   ```
   VERBOSE=1 make -j$NCPUS install 2>&1 | tee make-install.log
   ```

7. Run one Deephaven example which uses the installed client.
   This is a smoke test that the basic functionality
   is working end to end, and the build is properly configured.
   Note this assumes Deephaven server is running (see step 2),
   and the build created on step 7 is available in the same directory.

   ```
   cd $DHSRC/deephaven-core/cpp-client/deephaven/build/examples
   cd hello_world
   ./hello_world
   ```

8. (Optional) run the unit tests
   The tests get installed, you can just run:

    ```
    $DHCPP/bin/dhclient_tests
    ```

   If you want to build the tests from sources:

    ```
    cd $DHSRC/deephaven-core/cpp-client/deephaven/build/tests
    make -j$NCPUS
    ./tests
    ```
   This assumes the build created on step 7 is available in the same directory.

9. Building in different distributions or with older toolchains.
   While we don't support other linux distributions or GCC versions earlier
   than 11, this section provides some notes that may help you
   in that situation.

   * GCC 8 mixed with older versions of GNU as/binutils may fail to compile
     `roaring.c` with an error similar to:
     ```
     /tmp/cczCvQKd.s: Assembler messages:
     /tmp/cczCvQKd.s:45826: Error: no such instruction: `vpcompressb %zmm0,%zmm1{%k2}'
     /tmp/cczCvQKd.s:46092: Error: no such instruction: `vpcompressb %zmm0,%zmm1{%k1}'
     ```
     In that case, add `-DCMAKE_C_FLAGS=-DCROARING_COMPILER_SUPPORTS_AVX512=0`
     to the list of arguments to `cmake`.

   * Some platforms combining old versions of GCC and cmake may fail
     to set the cmake C++ standard to 20 without explicitly adding
     `-DCMAKE_CXX_STANDARD=20` to the list of arguments to `cmake`.
     Note the default mode for C++ is `-std=gnu++17` for GCC 11 through 13,
     so the explicit setting matters.

Notes
  (1) The standard assumptions for `Debug` and `Release` apply here.
      With a `Debug` build you get debug information which is useful during
      development and testing of your own code that depends on the client
      and indirectly on these libraries.  A `Release` build gives you
      optimized libraries that are faster and smaller but with no
      debugging information.  Note that while in general it is expected
      to be able to freely mix some `Debug` and `Release` code,
      some of the dependent libraries are incompatible; in particular,
      protobuf generates different code and code compiled for a `Release`
      target using protobuf header files will not link against a `Debug`
      version of protobuf.  To keep things simple, we suggest that you run
      a consistent setting for your code and all dependencies.
  (2) In Fedora, the packages needed for building:

      ```
      dnf -y groupinstall 'Development Tools'
      dnf -y install curl cmake gcc-c++ openssl-devel libcurl-devel
      ```

# Proto generated C++ stubs (intended for developers)

The protobuf and gRPC C++ stubs are not checked in. They are generated at build time by
`cpp-client/deephaven/dhclient/CMakeLists.txt` from the `.proto` sources in
`proto/proto-backplane-grpc/src/main/proto/deephaven_core/proto`, into the build tree under
`<build-dir>/dhclient/proto`. There is nothing to regenerate by hand; a normal build picks up
any change to the `.proto` files. Adding a new `.proto` file requires adding it to the
`PROTO_FILES` list in that `CMakeLists.txt`.
