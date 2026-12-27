# Releasing

What a release publishes, and how each part is built. None of it is tracked in git. Working on Flezha needs none of this page:
the tests read only the native library for your own platform, which
[Setting up a checkout](setting_up.md#the-native-library-for-java) builds.

## The artifacts

| Artifact | Where it is built to |
|---|---|
| The controller archive for linux-x86_64, macos-arm64 and macos-x86_64 | `_build/.dist/controller/`, by `make release-archive` on each platform |
| `libflz_core_ffi` for five platforms: linux-x64, linux-arm64, macos-x64, macos-arm64, windows-x64 | `sdk/java/flezha-sdk-native/src/main/resources/native/<platform>/` |
| The Java SDK jar, with the five native libraries inside | `sdk/java/flezha-sdk/dist/flezha-sdk.jar` |
| The Java test runner jar | `test/apps/java_runner/dist/java_runner.jar` |

## Built ahead, published on the tag

`.github/workflows/release.yml` prepares a release before it is one. A push to
`main` whose version has no tag yet builds everything below and runs every test
tier under every SDK, and publishes nothing. Pushing the `v*` tag on that commit,
or creating a GitHub release with it, then only attaches the files the green run
built, which takes about a minute. GitHub keeps them for 90 days. A tag on a
commit nobody prepared builds for itself first.

1. The controller archive is built on a Linux, an Apple Silicon and an Intel
   Mac runner, and each runs `scripts/release-archive.sh smoke` on its own
   runner: a controller starts from the unpacked archive, a runner connects and
   is given a relay, and the controller stops.
2. On Linux, each of the five platforms' native library and packages is built on
   a machine of its own (`scripts/build-dist.sh --triples <triple> --parts ...`),
   beside the plugin packages, the container image of each architecture and a
   check that the crates package.
3. The publication readiness gate runs
   (`python3 scripts/run_gates.py --run @release`), both jars are built, and
   everything is staged with one `SHA256SUMS.txt`.
4. The two macOS libraries are loaded once on a Mac of their own chip.
5. Only a tag attaches it all to the release. A failure anywhere attaches
   nothing, and a tag with a `-` in it, such as `v0.1.0-rc.1`, makes a
   pre-release.

[The publication readiness checklist](https://github.com/flezha/flezha/blob/main/docs/internal/publishing/readiness.md)
lists what has to be settled before a release, and
[Maturity](../publishing/maturity.md) what each part of Flezha promises.

## Publishing a release

The release workflow builds and attaches every artifact; uploading them to the
package registries is done by hand, in this order, because each step needs the
one before it. Each registry needs its account and token first: crates.io, Hex,
npm (the `@flezha` organisation), PyPI, RubyGems, Maven Central (the
`com.flezha` namespace and a GPG key) and Packagist.

1. **Tag the core** once the Release run of that commit is green. On `main`, `git tag v<version> && git push origin v<version>`,
   then wait for the workflow to attach the release. Fetch what it attached:
   `gh release download v<version> -R flezha/flezha -D dist`.
2. **The Rust crates**, from the core at the tag. Each one needs the ones before
   it on crates.io:
   ```sh
   cargo publish -p flz_transport
   cargo publish -p flz_core
   cargo publish -p flz_core_ffi
   cargo publish -p flezha-macros
   cargo publish -p flezha_runner
   ```
3. **The Elixir SDK.** Copy `dist/checksum-Elixir.Flezha.SDK.Native.exs` into
   `sdk/elixir`, then run `mix hex.publish` there. Git ignores the file: the Hex
   package carries it, and the package downloads its native library from the
   core's release.
4. **The Node SDK.** The five platform packages first, then the package that
   names them:
   ```sh
   for p in dist/flezha-sdk-*-<version>.tgz; do npm publish "$p" --access public; done
   (cd sdk/node && npm ci && npm run build && npm publish --access public)
   ```
5. **The Python SDK:** `twine upload dist/flezha-<version>-*.whl`.
6. **The Ruby SDK:** `for g in dist/flezha-<version>-*.gem; do gem push "$g"; done`.
7. **The Java SDK.** Put each `dist/libflz_core_ffi-<platform>.<ext>` into
   `sdk/java/flezha-sdk-native/src/main/resources/native/<platform>/` as
   `libflz_core_ffi.<ext>`, then run `mvn -P release -DskipTests deploy` in
   `sdk/java`, with a `central` server holding the Central Portal token in
   `~/.m2/settings.xml`. The upload waits in the Central Portal: check it there,
   then publish it.
8. **Tag every SDK repository** `v<version>`. The tag is the whole release for
   the Go SDK (its `cmd/flz-native` fetches the core library from the core's
   release) and for the PHP SDK, whose Composer plugin does the same; submit the
   PHP repository to Packagist once, the first time.
9. **The container image.** Take `image-amd64` and `image-arm64` from the run
   that built the release (`gh run download <run> -n image-amd64`), then
   `scripts/publish-image.sh --image image-<arch>.tar.gz` for each, from any host.

## Building them yourself

```sh
$ scripts/build-dist.sh             # on your machine; installs zig and cargo-zigbuild when missing
$ scripts/build-dist.sh --docker    # in the pinned build image; needs only Docker
```

Or fetch the published native libraries instead of cross-building them:

```sh
$ mvn -P native-build -f sdk/java/pom.xml package
```

The `native-build` profile downloads each platform missing from your tree from
the release that matches the pinned version, checks it against the manifest, and
leaves the ones you built alone. It is the only build path that uses the
network, and no test uses it.

### The build image

`deploy/docker/build/Dockerfile.dist` holds every tool the cross-build needs, so the
result does not depend on what your machine has installed:

| Tool | Where it lands |
|---|---|
| Eclipse Temurin JDK 21, the base image | `/opt/java/openjdk/` |
| Maven 3.9.9 | `/opt/apache-maven/` |
| Rust, with the five targets | `/usr/local/cargo/`, `/usr/local/rustup/` |
| `cargo-zigbuild` | `/usr/local/cargo/bin/` |
| `zig`, from the `ziglang` Python wheel | `/opt/zig-venv/` |

`--docker` mounts the repository at `/flezha` and runs as your own user, so the
output belongs to you. The Maven repository, the Cargo target directory and the
container's home directory live in the named volume `flezha-dist-build-cache`,
which keeps later runs fast. The first run builds the image. After editing
`Dockerfile.dist`, rebuild it:

```sh
$ FLEZHA_REBUILD_IMAGE=1 scripts/build-dist.sh --docker
```

A change to a pinned version in the image changes the next release built from
it, so the release notes say so.

## The Docker images

The controller image is built per architecture and published as one
multi-architecture image:
[the production Docker README](https://github.com/flezha/flezha/blob/main/deploy/docker/prod/README.md)
has the steps, the image size budget and the platforms. The development images
are built with the `make` targets in
[Setting up a checkout](setting_up.md#the-images), and published the same way.
