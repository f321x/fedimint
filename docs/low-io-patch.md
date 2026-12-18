# Low-IO patch (`FM_ROCKSDB_WAL_SYNC_INTERVAL_MS`)

Out-of-tree patch for <https://github.com/fedimint/fedimint/issues/8660>. Not upstream.
Ported from `lowio/v0.11.2-rc.0` onto the `v0.13.1` branch.

## What this branch already includes

`v0.13.1-lowio` is based on `v0.13.1-cherry-picks`, so it carries both:

- The upstream-bound reductions from the cherry-pick branch: recycled WAL files,
  a 16 MiB write buffer, flush-before-checkpoint, and batching of AlephBFT backup
  units into one commit per round.
- This out-of-tree patch: `FM_ROCKSDB_WAL_SYNC_INTERVAL_MS`, which bounds how often
  those remaining commits are `fsync`-ed.

The two are complementary. The cherry-picks reduce the number of synced commits;
the interval patch reduces the number of `fsync`s further when commits do happen.

## What the interval patch does

Upstream `fsync`s every RocksDB commit (`fedimint-rocksdb/src/lib.rs`, `set_sync(true)`).
AlephBFT persists its unit backups to RocksDB on the consensus critical path, generating a
constant stream of tiny synchronous writes even while the federation is idle. On
copy-on-write filesystems each `fsync` costs a fresh extent plus checksum updates, turning
tiny records into megabytes per second of physical writes.

When `FM_ROCKSDB_WAL_SYNC_INTERVAL_MS` is set, commits are written without `fsync` and a
`flush_wal(true)` is issued at most once per interval instead. That call syncs every live
WAL file, so it also makes all preceding commits durable — this is group commit, not
"durability off".

**Unset or `0` is the default and syncs every commit.** The patch is inert until you opt
in. Values above 60000 are rejected at startup.

## Enabling it

```ini
# in the [Container] section of your quadlet
Environment=FM_ROCKSDB_WAL_SYNC_INTERVAL_MS=5000
```

Start at 5000 (5s). **Measure rather than assume the benefit**: the interval only
suppresses WAL `fsync`s, and RocksDB still writes and `fsync`s an SST plus a MANIFEST
update on every memtable flush. This branch's larger 16 MiB write buffer and
flush-before-checkpoint make those flushes less frequent than on `lowio/v0.11.2-rc.0`.
Compare `pidstat -d -C fedimintd 60 5` before and after.

## What you give up

Un-`fsync`-ed commits sit in the OS page cache, so they survive process death, `SIGKILL`,
OOM-kill, `podman restart` and crashes of fedimintd itself. **Only a power loss or kernel
panic can discard them**, and only back to the last `fsync`-ed commit. (That assumes the
host page cache is the last buffer in the stack — a hypervisor disk cache or a network
block device underneath it widens the window.)

If that happens, up to `interval` of writes are lost and the guardian restarts with a
consistent-but-shorter database. Two consequences:

- Consensus state replays. Having *fewer* items than the federation is explicitly
  supported; the node refetches the rest from peers.
- The AlephBFT unit backup may be missing units the node already broadcast, so it can
  re-create different units for those rounds. Peers detect this, ignore the node's units
  for the remainder of that session (~3 min), and it rejoins on the next one.

The second point consumes your federation's entire Byzantine fault budget (1 of 4) for
those ~3 minutes. If a *second* guardian fails in that same window the federation stalls
until yours recovers. This is the real cost — accept it deliberately.

## Recovery mode interaction

Unlike `lowio/v0.11.2-rc.0`, this branch keeps `DBRecoveryMode::PointInTime` and WAL
recycling **unconditionally**, whether or not the interval is set.

This is deliberate. The old patch switched back to `TolerateCorruptedTailRecords` when the
interval was unset, but RocksDB disables WAL file recycling under that mode; restoring it
would silently undo one of the cherry-picked reductions. Keeping `PointInTime` also makes
the interval path safe: between two syncs several un-synced WAL files can be live at once,
and kernel writeback across separate files is unordered. A retired WAL can lose its tail
while a newer one is fully persisted, and `TolerateCorruptedTailRecords` would silently
stop reading the torn file, then replay the newer one in full, leaving a *hole* in the
middle. `PointInTime` stops at the first gap, which makes "consistent prefix" true rather
than merely hoped for.

The trade-off is the one already accepted by `v0.13.1-cherry-picks`: on corruption in the
middle of a WAL (a failing disk rather than a crash), `PointInTime` opens the database with
the writes before the corruption, where `TolerateCorruptedTailRecords` refuses to open it.

## Scope

The env var is process-global and read by every binary that opens a fedimint RocksDB —
`fedimint-cli`, the gateway, `fedimint-dbtool`, and the test harnesses. Set it only in the
fedimintd unit, not in a shared shell profile or compose-wide environment. In particular do
not have it set while running `fedimint-dbtool` writes. Startup logs a `WARN` naming the
database path whenever it is active.

## Building and running

See [`docs/container-build.md`](container-build.md). The build script defaults to the
nix-free podman path and tags the image `fedimintd:lowio` (plus a commit-specific tag).

## Version safety

The patch only changes local RocksDB persistence timing; it does not change consensus wire
formats, on-disk formats, or the crate version (`0.13.1`). A binary from this branch can run
in a mixed federation with guardians on `v0.13.1` in either direction, and the database can
be moved between branch and `v0.13.1` binaries.

After DKG there is no peer-to-peer version enforcement — `code_version` is frozen in the
persisted config and the runtime version is only reported, never checked. A patched binary
will not be rejected by your peers.

Do **not** use a patched binary during initial DKG if you changed the crate version or
added a vendor suffix: `code_version` is part of `ServerConfigConsensus` and every guardian
must hash identically. This branch keeps the `0.13.1` crate version unchanged, so DKG
compatibility with the release is preserved.
