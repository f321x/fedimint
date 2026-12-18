# Building a fedimintd container without Nix

The `v0.13.1-lowio` branch is based on `v0.13.1-cherry-picks` and carries both:

- the disk-write reductions first prepared on `v0.13.1-cherry-picks`:
  - `perf(rocksdb): recycle WAL files and flush less often`
  - `perf(consensus): write a round's AlephBFT backup units in one commit`
  - `fix(consensus): keep loading each AlephBFT backup unit once`
- the ported `FM_ROCKSDB_WAL_SYNC_INTERVAL_MS` out-of-tree patch from
  `lowio/v0.11.2-rc.0`, which bounds the RocksDB commit `fsync` rate when enabled.

See [`docs/low-io-patch.md`](low-io-patch.md) for what the interval patch does, how it
interacts with WAL recycling, and the durability trade-off it accepts.

## Building

```sh
scripts/build-lowio-container.sh
```

Requires only `podman`. The Rust toolchain and all build dependencies live in the builder
stage of `Containerfile.lowio`, so nothing is installed on the host. Expect 30-60 minutes and
several GB of scratch space on the first run — `librocksdb-sys` and `aws-lc-sys` dominate.

The image is tagged both:

- `fedimintd:lowio-<git-describe>` — the exact build
- `fedimintd:lowio` — a stable alias, so a quadlet does not need editing after each rebuild

The script refuses to build with Nix on a dirty tree; the default podman path builds the
working tree but warns, because the version stamped into the binary is still the commit.

## Using the image

```ini
[Container]
Image=localhost/fedimintd:lowio
Pull=never
# Optional: batch WAL fsyncs instead of syncing every commit (see docs/low-io-patch.md).
# Environment=FM_ROCKSDB_WAL_SYNC_INTERVAL_MS=5000
```

The image keeps the same entrypoint, `FM_DATA_DIR=/data`, workdir, volume and exposed ports
(`8173`, `8174`) as the official one, so an existing quadlet works unchanged.

Check what was built:

```sh
podman run --rm fedimintd:lowio fedimintd --version
```

## How the build works

`Containerfile.lowio` is a two-stage Debian build:

1. `rust:1.96-bookworm` installs `clang`/`libclang`, `cmake`, `pkg-config` and the
   `libssl`/`libsqlite3`/`zlib` headers, then runs
   `cargo build --release --locked --bin fedimintd`. `--locked` builds exactly the
   dependency versions in `Cargo.lock`.
2. `debian:bookworm-slim` gets only the runtime libraries and
   `misc/fedimintd-container-entrypoint.sh`.

`.dockerignore` excludes `.git`, so `fedimint-build` cannot read the commit from the
checkout. The script passes it explicitly via
`FEDIMINT_BUILD_FORCE_GIT_HASH=$(git rev-parse HEAD)`.

This image is **not byte-identical** to the official release image: upstream builds a Nix
layered image, this is Debian bookworm. It is functionally equivalent, which is sufficient
for testing.

## Reproducing the official image instead

```sh
scripts/build-lowio-container.sh --nix
```

That path needs `nix` with flakes and builds `.#container.fedimintd`, i.e. the same Nix
image definition used by upstream. It refuses to build on a dirty tree because Nix flakes
only see git-tracked files and would otherwise silently build unpatched source.

## Version safety

The branch does not change any consensus wire format relative to `v0.13.1`; it only changes
local RocksDB and AlephBFT backup persistence. A binary built from this branch can run in a
federation with guardians on the `v0.13.1` release tag in either direction. The
`FM_ROCKSDB_WAL_SYNC_INTERVAL_MS` patch changes only local fsync timing, with the same
compatibility.

The `code_version` written into `ServerConfigConsensus` during DKG comes from the crate
version (`0.13.1`), not from the git hash stamped into the binary; the hash is only reported
at startup and by `fedimintd --version`. This branch keeps the `0.13.1` crate version and
adds no vendor suffix, so DKG compatibility with the release is unchanged.

If you bump the crate version or build with a vendor suffix, mixed-version DKG will be
rejected as intended: `code_version` is part of `ServerConfigConsensus` and every guardian
must hash it identically.
