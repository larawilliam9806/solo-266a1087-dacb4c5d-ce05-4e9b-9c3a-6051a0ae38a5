"""Content-addressed block store with capacity-based FIFO eviction.

Design summary
--------------
* Backup bytes are split into fixed-length chunks.  Each chunk is stored in
  a sharded directory keyed by its SHA-256 digest, so identical chunks are
  written and counted exactly once (deduplication within and across backups).
* Capacity is measured by the total byte size of *distinct* blocks held.
* When a new backup does not fit, whole backups are evicted in FIFO order
  (oldest first), stopping as soon as enough distinct bytes can be released.
  Admittance never waits for in-flight restores.
* Blocks pinned by an in-flight restore survive eviction: they remain on
  disk and keep counting against capacity until every restore using them
  finishes, even when no backup references them any more ("orphan" blocks).

Persistence model (version 2)
-----------------------------
A full-state *snapshot* (``manifest.json``) plus an append-only *journal*
(``journal.ndjson``) are together the source of truth on restart:

* A regular commit never rewrites the full backup list.  It appends exactly
  one small, checksummed journal record describing only the newly admitted
  backup and the backups evicted in the same round.  Registration of the new
  backup and eviction therefore become a single atomic change.
* The journal is replayed on top of the snapshot at startup.  A torn tail
  (crash mid-append) fails its checksum and is truncated, so every durable
  prefix stays recoverable.
* Periodic *compaction* rewrites the snapshot from the in-memory state and
  clears the journal.  It runs automatically once the journal grows past
  ``max(2 x snapshot size, 4 KiB)`` (and when a snapshot does not yet exist),
  so with a stable retained set neither the on-disk manifest footprint nor
  the amount of data read on restart keeps growing with the cumulative number
  of rotations; it can also be triggered explicitly.
* Legacy version-1 manifests (full list in ``manifest.json`` with a
  ``manifest.json.bak`` copy) are migrated automatically on first startup.
* Block files are reconciled against the recovered state at startup:
  unreferenced files are removed and referenced-but-missing files are fatal.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import AsyncIterator

import anyio

# Snapshot holding the full compacted state.
MANIFEST_NAME = "manifest.json"
MANIFEST_TMP = "manifest.json.tmp"
# Legacy v1 backup copy (v2 keeps state recoverable via snapshot + journal).
MANIFEST_BAK = "manifest.json.bak"
# Append-only delta journal, one JSON object per line.
JOURNAL_NAME = "journal.ndjson"
# During compaction the live journal is atomically renamed here; a leftover
# means a crash between the snapshot rewrite and journal removal, in which
# case it is still replayed and then cleaned up on the next startup.
JOURNAL_ARCHIVE_NAME = "journal.ndjson.old"
BLOCKS_DIRNAME = "blocks"
TMP_DIRNAME = "tmp"

SNAPSHOT_VERSION = 2
# Never compact on every tiny commit: below this floor the journal is left
# alone even when it is larger than the (possibly empty) snapshot.
COMPACTION_MIN_BYTES = 4 * 1024
COMPACTION_RATIO = 2


class InsufficientCapacityError(Exception):
    """Even after evicting every evictable backup, the backup cannot fit."""


class BackupNotFoundError(Exception):
    """The backup id is unknown (never existed or already evicted)."""


class StorageSaveError(Exception):
    """Persisting the backup failed; all previously stored backups survive."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _fsync_dir(path: str) -> None:
    """Best-effort fsync of a directory so renames/unlinks survive power loss."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


@dataclass
class BackupRecord:
    id: str
    filename: str | None
    size: int
    chunk_size: int
    created_at: str
    seq: int
    # Ordered (digest, size) list; its order defines the original byte stream.
    blocks: list[tuple[str, int]] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "filename": self.filename,
            "size": self.size,
            "chunk_size": self.chunk_size,
            "created_at": self.created_at,
            "seq": self.seq,
            "blocks": [[digest, size] for digest, size in self.blocks],
        }

    @classmethod
    def from_dict(cls, data: dict) -> "BackupRecord":
        return cls(
            id=data["id"],
            filename=data.get("filename"),
            size=int(data["size"]),
            chunk_size=int(data["chunk_size"]),
            created_at=data["created_at"],
            seq=int(data["seq"]),
            blocks=[(str(d), int(s)) for d, s in data.get("blocks", [])],
        )


@dataclass
class JournalEntry:
    """One atomic round of changes: one admitted backup and its evictions."""

    seq: int
    added: BackupRecord
    evicted: list[str]

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "added": self.added.to_dict(),
            "evicted": list(self.evicted),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "JournalEntry":
        if not isinstance(data, dict):
            raise ValueError("journal record must be an object")
        entry = cls(
            seq=int(data["seq"]),
            added=BackupRecord.from_dict(data["added"]),
            evicted=[str(b) for b in data.get("evicted", [])],
        )
        if not isinstance(data.get("evicted"), list):
            raise ValueError("journal field 'evicted' must be a list")
        return entry


class BackupStore:
    def __init__(self, data_dir: str, capacity_bytes: int, chunk_size: int) -> None:
        self.data_dir = data_dir
        self.capacity_bytes = int(capacity_bytes)
        self.chunk_size = int(chunk_size)

        self.blocks_dir = os.path.join(self.data_dir, BLOCKS_DIRNAME)
        self.tmp_dir = os.path.join(self.data_dir, TMP_DIRNAME)
        self.manifest_path = os.path.join(self.data_dir, MANIFEST_NAME)
        self.manifest_tmp_path = os.path.join(self.data_dir, MANIFEST_TMP)
        self.manifest_bak_path = os.path.join(self.data_dir, MANIFEST_BAK)
        self.journal_path = os.path.join(self.data_dir, JOURNAL_NAME)
        self.journal_archive_path = os.path.join(
            self.data_dir, JOURNAL_ARCHIVE_NAME
        )

        # Serialises uploads/eviction and protects all mutable state below.
        self._lock = anyio.Lock()

        self._block_refs: dict[str, int] = {}       # digest -> size
        self._backups: dict[str, BackupRecord] = {}
        self._order: list[str] = []                  # FIFO, oldest first
        self._pins: dict[str, int] = {}              # digest -> restore count
        # digest -> size for blocks kept on disk only by in-flight restores.
        self._orphan_bytes: dict[str, int] = {}
        self._seq = 0
        self._active_restores = 0
        # Highest journal sequence already applied; snapshots apply up to and
        # including this number, journal entries must follow it consecutively.
        self._journal_seq = 0

    # ------------------------------------------------------------------ paths
    def block_path(self, digest: str) -> str:
        return os.path.join(self.blocks_dir, digest[:2], digest[2:4], digest)

    def _staging_path(self, upload_id: str, digest: str) -> str:
        return os.path.join(self.tmp_dir, f"stg-{upload_id}-{digest}")

    def _has_block(self, digest: str) -> bool:
        return digest in self._block_refs or digest in self._orphan_bytes

    # ---------------------------------------------------------------- startup
    async def startup(self) -> None:
        os.makedirs(self.blocks_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        await anyio.to_thread.run_sync(self._recover_state)
        referenced = set(self._block_refs)
        await anyio.to_thread.run_sync(self._reconcile_blocks, referenced)
        await anyio.to_thread.run_sync(self._cleanup_tmp)
        await anyio.to_thread.run_sync(self._cleanup_stale_manifest_tmp)

    def _recover_state(self) -> None:
        snapshot = self._read_snapshot()
        if snapshot is not None:
            self._apply_snapshot(snapshot)
        # A leftover archive means a previous compaction crashed after the new
        # snapshot was published but before the folded journal was removed.
        # Replay live deltas first, then any archived ones, each chaining on
        # the sequence applied so far; entries already folded into the snapshot
        # are detected as stale and simply skipped.
        self._replay_journal_file(self.journal_path, truncate_bad_tail=True)
        self._replay_journal_file(
            self.journal_archive_path, truncate_bad_tail=False
        )
        if os.path.exists(self.journal_archive_path):
            try:
                os.unlink(self.journal_archive_path)
            except FileNotFoundError:
                pass
            _fsync_dir(self.data_dir)

    def _read_snapshot(self) -> dict | None:
        """Load the v2 snapshot, migrating a legacy v1 manifest if needed."""
        if os.path.exists(self.manifest_path):
            with open(self.manifest_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if data.get("version") == SNAPSHOT_VERSION:
                return data
            # A pre-upgrade v1 full-list manifest: hand it to migration.
            return self._migrate_legacy(data)
        if os.path.exists(self.manifest_bak_path):
            with open(self.manifest_bak_path, "r", encoding="utf-8") as fh:
                legacy = json.load(fh)
            return self._migrate_legacy(legacy)
        return None

    def _migrate_legacy(self, legacy: dict) -> dict:
        """Turn a v1 full-list manifest into an in-memory v2 snapshot.

        Backup ids, FIFO ordering and per-backup sequence numbers are carried
        over untouched, so existing backups keep their original numbers and
        later rotations continue in the original intake order.  The legacy
        files are replaced by the v2 snapshot and removed before startup
        completes.
        """
        if not isinstance(legacy, dict) or "backups" not in legacy:
            raise RuntimeError("corrupt storage: unrecognised manifest format")
        snapshot = {
            "version": SNAPSHOT_VERSION,
            "capacity_bytes": int(
                legacy.get("capacity_bytes", self.capacity_bytes)
            ),
            "chunk_size": int(legacy.get("chunk_size", self.chunk_size)),
            "next_seq": int(legacy.get("next_seq", 0)),
            "journal_seq": int(legacy.get("next_seq", 0)) - 1,
            "backups": legacy["backups"],
        }
        self._write_snapshot_sync(snapshot)
        for stale in (self.manifest_bak_path, self.journal_path,
                      self.journal_archive_path):
            try:
                os.unlink(stale)
            except FileNotFoundError:
                pass
        _fsync_dir(self.data_dir)
        return snapshot

    def _apply_snapshot(self, data: dict) -> None:
        self.capacity_bytes = int(data.get("capacity_bytes", self.capacity_bytes))
        self.chunk_size = int(data.get("chunk_size", self.chunk_size))
        self._seq = int(data.get("next_seq", 0))
        self._journal_seq = int(data.get("journal_seq", data.get("next_seq", 0) - 1))
        self._backups.clear()
        self._order.clear()
        self._block_refs.clear()
        for item in data.get("backups", []):
            record = BackupRecord.from_dict(item)
            self._backups[record.id] = record
            self._order.append(record.id)
            for digest, size in record.blocks:
                self._block_refs.setdefault(digest, size)

    def _replay_journal_file(
        self, path: str, truncate_bad_tail: bool
    ) -> None:
        """Replay one checksummed journal file on top of the loaded state.

        Every line is independently checksummed.  The first malformed/torn
        line ends replay; for the live journal the file is truncated back to
        the last good byte offset so a partial append from a crash cannot be
        resurrected.  Records already folded into a snapshot (a leftover
        compaction archive) are skipped rather than treated as a gap.
        """
        if not os.path.exists(path):
            return
        with open(path, "rb") as fh:
            raw = fh.read()

        good_offset = 0
        for line in raw.splitlines(keepends=True):
            try:
                entry = self._decode_journal_line(line)
            except (ValueError, KeyError, TypeError, json.JSONDecodeError):
                break
            if entry.seq <= self._journal_seq:
                # Already applied via a newer snapshot: skip silently.
                good_offset += len(line)
                continue
            if entry.seq != self._journal_seq + 1:
                break
            self._apply_journal_entry(entry)
            self._journal_seq = entry.seq
            good_offset += len(line)

        if truncate_bad_tail and good_offset != len(raw):
            self._truncate_journal(good_offset)

    @staticmethod
    def _decode_journal_line(line: bytes) -> JournalEntry:
        envelope = json.loads(line.decode("utf-8"))
        if not isinstance(envelope, dict) or "sha256" not in envelope:
            raise ValueError("journal record missing checksum")
        digest = str(envelope["sha256"])
        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            raise ValueError("journal record missing payload")
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        actual = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        if not hmac.compare_digest(actual, digest):
            raise ValueError("journal record checksum mismatch")
        return JournalEntry.from_dict(payload)

    def _apply_journal_entry(self, entry: JournalEntry) -> None:
        # Eviction and admission are one logical change; replay both together.
        for backup_id in entry.evicted:
            record = self._backups.pop(backup_id, None)
            if record is not None:
                try:
                    self._order.remove(backup_id)
                except ValueError:
                    pass
        self._backups[entry.added.id] = entry.added
        if entry.added.id not in self._order:
            self._order.append(entry.added.id)
        self._seq = max(self._seq, entry.added.seq + 1)
        # Rebuild the live reference map from the surviving backups: an entry
        # may evict the only backup referencing a block, so refs cannot simply
        # accumulate across replay.  (Pinned orphans never survive a restart.)
        self._block_refs.clear()
        for backup_id in self._order:
            for digest, size in self._backups[backup_id].blocks:
                self._block_refs.setdefault(digest, size)

    def _truncate_journal(self, offset: int) -> None:
        with open(self.journal_path, "r+b") as fh:
            fh.truncate(offset)
            fh.flush()
            os.fsync(fh.fileno())
        _fsync_dir(self.data_dir)

    def _reconcile_blocks(self, referenced: set[str]) -> None:
        on_disk: set[str] = set()
        if os.path.isdir(self.blocks_dir):
            for shard1 in os.scandir(self.blocks_dir):
                if not shard1.is_dir():
                    continue
                for shard2 in os.scandir(shard1.path):
                    if not shard2.is_dir():
                        continue
                    for block in os.scandir(shard2.path):
                        if block.is_file():
                            on_disk.add(block.name)
        # Orphan files from a crash mid-commit are safe to drop: the recovered
        # manifest is the sole authority on which blocks must exist.
        for digest in on_disk - referenced:
            try:
                os.unlink(self.block_path(digest))
            except FileNotFoundError:
                pass
        missing = [d for d in referenced if not os.path.exists(self.block_path(d))]
        if missing:
            raise RuntimeError(
                f"corrupt storage: {len(missing)} referenced block(s) missing, "
                f"first: {missing[0]}"
            )

    def _cleanup_tmp(self) -> None:
        if not os.path.isdir(self.tmp_dir):
            return
        for entry in os.scandir(self.tmp_dir):
            if entry.is_file():
                try:
                    os.unlink(entry.path)
                except FileNotFoundError:
                    pass

    def _cleanup_stale_manifest_tmp(self) -> None:
        try:
            os.unlink(self.manifest_tmp_path)
        except FileNotFoundError:
            pass

    # ------------------------------------------------------------- snapshot
    def _snapshot_dict(self) -> dict:
        return {
            "version": SNAPSHOT_VERSION,
            "capacity_bytes": self.capacity_bytes,
            "chunk_size": self.chunk_size,
            "next_seq": self._seq,
            "journal_seq": self._journal_seq,
            "backups": [self._backups[b].to_dict() for b in self._order],
        }

    def _write_snapshot_sync(self, snapshot: dict) -> None:
        payload = json.dumps(snapshot, ensure_ascii=False)
        with open(self.manifest_tmp_path, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(self.manifest_tmp_path, self.manifest_path)
        _fsync_dir(self.data_dir)

    def _encode_journal_line(self, entry: JournalEntry) -> bytes:
        payload = entry.to_dict()
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        envelope = {"sha256": digest, "payload": payload}
        return (json.dumps(envelope, ensure_ascii=False) + "\n").encode("utf-8")

    def _append_journal_sync(self, entry: JournalEntry) -> None:
        line = self._encode_journal_line(entry)
        # Plain append plus fsync: the store serialises commits with a lock,
        # and a torn tail is detected by checksum and truncated on recovery.
        with open(self.journal_path, "ab") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
        _fsync_dir(self.data_dir)

    def _clear_journal_sync(self) -> None:
        with open(self.journal_path, "wb") as fh:
            fh.flush()
            os.fsync(fh.fileno())
        _fsync_dir(self.data_dir)

    def _compaction_due(self) -> bool:
        if not os.path.exists(self.manifest_path):
            return True
        try:
            journal_size = os.path.getsize(self.journal_path)
            snapshot_size = os.path.getsize(self.manifest_path)
        except OSError:
            return False
        if journal_size < COMPACTION_MIN_BYTES:
            return False
        return journal_size >= COMPACTION_RATIO * max(snapshot_size, 1)

    async def compact(self) -> dict:
        """Rewrite a full snapshot from live state and drop the journal.

        Failures leave the previous snapshot and journal intact, so recovery
        semantics never depend on compaction succeeding.
        """
        async with self._lock:
            await anyio.to_thread.run_sync(self._compact_sync)
        return self.manifest_stats()

    def _compact_sync(self) -> None:
        # 1. Publish the new snapshot (atomic rename + directory fsync).
        snapshot = self._snapshot_dict()
        self._write_snapshot_sync(snapshot)
        # 2. Move the folded journal aside atomically.  If the process dies
        #    right here, the next startup replays this archive against the new
        #    snapshot (its seqs are <= journal_seq and are skipped) and then
        #    deletes it; no committed delta can be lost or double-applied.
        if os.path.exists(self.journal_path):
            os.replace(self.journal_path, self.journal_archive_path)
            _fsync_dir(self.data_dir)
        # 3. A fresh empty live journal for subsequent commits.
        self._clear_journal_sync()
        # 4. The archive is no longer needed once the empty journal is durable.
        if os.path.exists(self.journal_archive_path):
            os.unlink(self.journal_archive_path)
            _fsync_dir(self.data_dir)

    def manifest_stats(self) -> dict:
        snapshot_bytes = 0
        journal_bytes = 0
        if os.path.exists(self.manifest_path):
            snapshot_bytes = os.path.getsize(self.manifest_path)
        if os.path.exists(self.journal_path):
            journal_bytes = os.path.getsize(self.journal_path)
        return {
            "snapshot_bytes": snapshot_bytes,
            "journal_bytes": journal_bytes,
            "manifest_bytes": snapshot_bytes + journal_bytes,
            "journal_seq": self._journal_seq,
        }

    # ------------------------------------------------------------- statistics
    @property
    def used_bytes(self) -> int:
        return sum(self._block_refs.values()) + sum(self._orphan_bytes.values())

    def stats(self) -> dict:
        return {
            "capacity_bytes": self.capacity_bytes,
            "used_bytes": self.used_bytes,
            "free_bytes": max(0, self.capacity_bytes - self.used_bytes),
            "distinct_blocks": len(self._block_refs) + len(self._orphan_bytes),
            "backup_count": len(self._backups),
            "active_restores": self._active_restores,
            "chunk_size": self.chunk_size,
            **self.manifest_stats(),
        }

    def list_backups(self) -> list[dict]:
        return [self._backups[b].to_dict() for b in self._order]

    def get_backup(self, backup_id: str) -> BackupRecord:
        record = self._backups.get(backup_id)
        if record is None:
            raise BackupNotFoundError(backup_id)
        return record

    # ----------------------------------------------------------------- upload
    async def save_backup(
        self, stream: AsyncIterator[bytes], filename: str | None
    ) -> dict:
        upload_id = uuid.uuid4().hex
        ordered: list[tuple[str, int]] = []
        seen: set[str] = set()
        staged: set[str] = set()
        total_size = 0
        whole = hashlib.sha256()
        buf = bytearray()
        chunk_size = self.chunk_size

        async def handle(chunk: bytes) -> None:
            digest = hashlib.sha256(chunk).hexdigest()
            ordered.append((digest, len(chunk)))
            if digest in seen or self._has_block(digest):
                return
            seen.add(digest)
            path = self._staging_path(upload_id, digest)
            await anyio.to_thread.run_sync(self._write_staging, path, chunk)
            staged.add(digest)

        try:
            async for piece in stream:
                if not piece:
                    continue
                buf.extend(piece)
                whole.update(piece)
                total_size += len(piece)
                while len(buf) >= chunk_size:
                    await handle(bytes(buf[:chunk_size]))
                    del buf[:chunk_size]
            if buf:
                await handle(bytes(buf))
            # An empty upload produces no blocks and needs no staging files.
        except Exception:
            await self._discard_staging(upload_id, staged)
            raise

        try:
            result = await self._commit(
                upload_id=upload_id,
                filename=filename,
                ordered=ordered,
                total_size=total_size,
                whole_sha256=whole.hexdigest(),
                staged=staged,
            )
        except InsufficientCapacityError:
            await self._discard_staging(upload_id, staged)
            raise
        except Exception as exc:
            await self._discard_staging(upload_id, staged)
            raise StorageSaveError(str(exc)) from exc
        return result

    @staticmethod
    def _write_staging(path: str, data: bytes) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())

    async def _discard_staging(self, upload_id: str, staged: set[str]) -> None:
        def _remove() -> None:
            for digest in staged:
                try:
                    os.unlink(self._staging_path(upload_id, digest))
                except FileNotFoundError:
                    pass

        await anyio.to_thread.run_sync(_remove)

    # ----------------------------------------------------------------- commit
    async def _commit(
        self,
        upload_id: str,
        filename: str | None,
        ordered: list[tuple[str, int]],
        total_size: int,
        whole_sha256: str,
        staged: set[str],
    ) -> dict:
        async with self._lock:
            new_needed = self._distinct_new_bytes(ordered)
            to_evict = self._plan_eviction(ordered, new_needed)

            # 1. Move staged blocks into their final sharded locations.
            await anyio.to_thread.run_sync(self._place_staged, upload_id, staged)

            try:
                # 2. Build the post-commit view without touching live state.
                evicted_set = set(to_evict)
                live_refs: dict[str, int] = {}
                for backup_id in self._order:
                    if backup_id in evicted_set:
                        continue
                    for digest, size in self._backups[backup_id].blocks:
                        live_refs.setdefault(digest, size)
                for digest, size in ordered:
                    live_refs.setdefault(digest, size)

                dead = [d for d in self._block_refs if d not in live_refs]
                deletable = [d for d in dead if self._pins.get(d, 0) == 0]
                pinned_orphans = [d for d in dead if self._pins.get(d, 0) > 0]

                new_block_refs = {
                    d: s for d, s in self._block_refs.items() if d not in dead
                }
                for digest, size in ordered:
                    new_block_refs.setdefault(digest, size)

                record = BackupRecord(
                    id=upload_id,
                    filename=filename,
                    size=total_size,
                    chunk_size=self.chunk_size,
                    created_at=_utc_now_iso(),
                    seq=self._seq,
                    blocks=list(ordered),
                )
                new_backups = {
                    bid: rec
                    for bid, rec in self._backups.items()
                    if bid not in evicted_set
                }
                new_backups[upload_id] = record
                new_order = [b for b in self._order if b not in evicted_set]
                new_order.append(upload_id)

                # Sizes of blocks that survive only because of in-flight
                # restores; captured from the old live map before swapping.
                orphan_sizes = {d: self._block_refs[d] for d in pinned_orphans}
                old_orphan_snapshot = dict(self._orphan_bytes)

                new_orphans: dict[str, int] = {}
                for digest, size in old_orphan_snapshot.items():
                    if digest in live_refs:
                        continue  # reclaimed by a surviving/new backup
                    new_orphans[digest] = size
                for digest in pinned_orphans:
                    new_orphans.setdefault(digest, orphan_sizes[digest])
                    new_block_refs.pop(digest, None)

                entry = JournalEntry(
                    seq=self._journal_seq + 1,
                    added=record,
                    evicted=list(to_evict),
                )
            except Exception:
                await self._discard_staging(upload_id, staged)
                raise

            # 3. Make the change durable *before* swapping in-memory state.
            #    The journal record is the single atomic unit that contains
            #    both the new registration and this round's evictions.  If
            #    this fails, the pre-commit manifest remains the only durable
            #    state and keeps serving restores before and after restart;
            #    placed blocks are harmless orphans reconciled at startup.
            try:
                await anyio.to_thread.run_sync(self._append_journal_sync, entry)
            except OSError as exc:
                await self._discard_staging(upload_id, staged)
                raise StorageSaveError(str(exc)) from exc

            # 4. Durable commit point reached: publish the new view.
            self._block_refs = new_block_refs
            self._backups = new_backups
            self._order = new_order
            self._orphan_bytes = new_orphans
            self._seq += 1
            self._journal_seq = entry.seq

            # 5. Periodic housekeeping: fold the journal into a fresh snapshot
            #    so manifest footprint and restart replay stay bounded as
            #    rotations accumulate.  A failure here never undoes the commit.
            if self._compaction_due():
                try:
                    await anyio.to_thread.run_sync(self._compact_sync)
                except OSError:
                    pass

            # 6. Manifest is durable. Remove blocks no one references or pins.
            await anyio.to_thread.run_sync(self._delete_blocks, deletable)
            await self._discard_staging(upload_id, staged)

            return record.to_dict() | {
                "sha256": whole_sha256,
                "new_distinct_bytes": new_needed,
                "evicted_backup_ids": to_evict,
            }

    def _distinct_new_bytes(self, ordered: list[tuple[str, int]]) -> int:
        seen: set[str] = set()
        total = 0
        for digest, size in ordered:
            if digest in seen or self._has_block(digest):
                continue
            seen.add(digest)
            total += size
        return total

    def _plan_eviction(
        self, ordered: list[tuple[str, int]], new_needed: int
    ) -> list[str]:
        """Return the FIFO prefix of backups that must be evicted."""
        if self.used_bytes + new_needed <= self.capacity_bytes:
            return []

        to_evict: list[str] = []
        for backup_id in self._order:
            to_evict.append(backup_id)
            if self._eviction_prefix_fits(to_evict, new_needed):
                return to_evict

        raise InsufficientCapacityError(
            f"backup requires {new_needed} new distinct byte(s); capacity "
            f"{self.capacity_bytes} byte(s) cannot be satisfied even after "
            "evicting every stored backup"
        )

    def _eviction_prefix_fits(self, evicted: list[str], new_needed: int) -> bool:
        evicted_set = set(evicted)
        evicted_hashes: set[str] = set()
        live_hashes: set[str] = set()
        for backup_id in self._order:
            target = evicted_hashes if backup_id in evicted_set else live_hashes
            for digest, _ in self._backups[backup_id].blocks:
                target.add(digest)

        releasable = 0
        for digest in evicted_hashes - live_hashes:
            # Pinned blocks stay on disk and keep costing whether they are
            # still referenced by a backup or already accounted as orphans.
            if self._pins.get(digest, 0) > 0:
                continue
            # An unpinned hash must resolve to a live block reference; orphan
            # entries are always pinned, so they are excluded above.
            releasable += self._block_refs[digest]
        return self.used_bytes - releasable + new_needed <= self.capacity_bytes

    def _place_staged(self, upload_id: str, staged: set[str]) -> None:
        for digest in staged:
            src = self._staging_path(upload_id, digest)
            dst = self.block_path(digest)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            # Content is addressed by digest; overwriting an identical file
            # placed by a concurrent upload is harmless.
            os.replace(src, dst)

    def _delete_blocks(self, digests: list[str]) -> None:
        for digest in digests:
            try:
                os.unlink(self.block_path(digest))
            except FileNotFoundError:
                pass

    # ---------------------------------------------------------------- restore
    async def open_restore(self, backup_id: str) -> tuple[BackupRecord, set[str]]:
        async with self._lock:
            record = self._backups.get(backup_id)
            if record is None:
                raise BackupNotFoundError(backup_id)
            # Pin each *distinct* block once even if a backup repeats the same
            # content block, so the count is balanced by close_restore().
            pinned = {digest for digest, _ in record.blocks}
            for digest in pinned:
                self._pins[digest] = self._pins.get(digest, 0) + 1
            self._active_restores += 1
            return record, pinned

    async def read_block(self, digest: str) -> bytes:
        def _read() -> bytes:
            with open(self.block_path(digest), "rb") as fh:
                return fh.read()

        return await anyio.to_thread.run_sync(_read)

    async def close_restore(self, pinned: set[str]) -> None:
        async with self._lock:
            self._active_restores = max(0, self._active_restores - 1)
            expired: list[str] = []
            for digest in pinned:
                count = self._pins.get(digest, 0) - 1
                if count <= 0:
                    self._pins.pop(digest, None)
                else:
                    self._pins[digest] = count
                if digest not in self._pins and digest in self._orphan_bytes:
                    expired.append(digest)
            for digest in expired:
                self._orphan_bytes.pop(digest, None)
                try:
                    os.unlink(self.block_path(digest))
                except FileNotFoundError:
                    pass
