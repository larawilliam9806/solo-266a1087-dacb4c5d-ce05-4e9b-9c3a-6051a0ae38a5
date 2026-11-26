"""Tests for the snapshot + delta-journal manifest and its crash semantics."""

import json
import os

import pytest

from conftest import count_block_files, make_app, make_async_client, upload
from app.storage import (
    COMPACTION_MIN_BYTES,
    JOURNAL_NAME,
    MANIFEST_BAK,
    MANIFEST_NAME,
    BackupStore,
)
from tests.test_eviction_and_restore import _feed


def _paths(tmp_path):
    base = str(tmp_path)
    return (
        base,
        os.path.join(base, MANIFEST_NAME),
        os.path.join(base, JOURNAL_NAME),
        os.path.join(base, MANIFEST_BAK),
    )


def _read_journal(data_dir):
    path = os.path.join(data_dir, JOURNAL_NAME)
    if not os.path.exists(path):
        return []
    entries = []
    with open(path, "rb") as fh:
        for line in fh.read().splitlines():
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError:
                # Deliberately torn tails in crash tests are not valid JSON.
                continue
    return entries


@pytest.mark.asyncio
async def test_regular_commit_appends_one_delta_with_add_and_eviction(tmp_path):
    """A normal intake writes one small journal record holding both the new
    registration and this round's evictions; no full-list snapshot rewrite."""
    app = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app) as client:
        a = (await upload(client, b"A" * 16)).json()
        b = (await upload(client, b"B" * 16)).json()
        # Fold the warm-up commits into a baseline snapshot so the next
        # ordinary intake can be observed as a pure journal append.
        assert (await client.post("/storage/compact")).status_code == 200

        base, snapshot, journal, _bak = _paths(tmp_path)
        assert os.path.exists(snapshot)  # first commit bootstraps a snapshot
        snapshot_bytes_after_first = os.path.getsize(snapshot)

        # This commit evicts A and admits C in one atomic journal record.
        c = (await upload(client, b"C" * 16)).json()
        assert c["evicted_backup_ids"] == [a["id"]]

        # The full snapshot was not rewritten for this ordinary commit...
        assert os.path.getsize(snapshot) == snapshot_bytes_after_first
        # ...and exactly one delta line landed in the journal.
        entries = _read_journal(base)
        assert len(entries) == 1
        payload = entries[0]["payload"]
        assert payload["added"]["id"] == c["id"]
        assert payload["evicted"] == [a["id"]]
        assert "sha256" in entries[0]

        # The surviving backup is still the one recorded at intake time.
        listing = (await client.get("/backups")).json()["backups"]
        assert [item["id"] for item in listing] == [b["id"], c["id"]]


@pytest.mark.asyncio
async def test_manifest_footprint_and_restart_reads_stay_bounded(tmp_path):
    """With a stable retained set, repeated rotations must not keep growing
    the on-disk manifest nor the amount of manifest data read on restart."""
    app = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    warmup = 40
    rotations = 80
    async with make_async_client(app) as client:
        for i in range(warmup):
            r = await upload(client, bytes([i % 256]) * 16)
            assert r.status_code == 201
        stats_warm = (await client.get("/storage")).json()
        assert stats_warm["backup_count"] == 2  # capacity retains two backups

    base, snapshot, journal, _bak = _paths(tmp_path)
    footprint_warm = os.path.getsize(snapshot) + os.path.getsize(journal)

    app2 = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app2) as client:
        for i in range(rotations):
            r = await upload(client, bytes([(i + 99) % 256]) * 16)
            assert r.status_code == 201
            assert len(r.json()["evicted_backup_ids"]) == 1
        stats_after = (await client.get("/storage")).json()
        assert stats_after["backup_count"] == 2

    footprint_after = os.path.getsize(snapshot) + os.path.getsize(journal)

    # Auto-compaction keeps the total within one threshold window of the size
    # observed after warm-up, instead of growing with every rotation.
    assert footprint_after <= footprint_warm + 2 * COMPACTION_MIN_BYTES
    # And it is far below what appending every rotation without compaction
    # would have accumulated (each delta alone is a few hundred bytes).
    assert footprint_after < (warmup + rotations) * 100

    # A restart only has to read the bounded snapshot + journal payload.
    app3 = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app3) as client:
        stats = (await client.get("/storage")).json()
        assert stats["backup_count"] == 2
        assert stats["manifest_bytes"] == footprint_after
        # The two retained backups remain downloadable by their original ids.
        for item in (await client.get("/backups")).json()["backups"]:
            dl = await client.get(f"/backups/{item['id']}/download")
            assert dl.status_code == 200


@pytest.mark.asyncio
async def test_legacy_v1_manifest_is_migrated_with_ids_and_order(tmp_path):
    """Upgrading in place keeps original backup numbers, block bytes, FIFO
    order and sequence progression; the legacy .bak copy is retired."""
    base, snapshot, journal, bak = _paths(tmp_path)
    blocks = os.path.join(base, "blocks")
    os.makedirs(blocks, exist_ok=True)

    def digest_hex(data: bytes) -> str:
        import hashlib

        return hashlib.sha256(data).hexdigest()

    block_a, block_b = b"A" * 16, b"B" * 16
    digests = [digest_hex(block_a), digest_hex(block_b)]
    for blob, digest in ((block_a, digests[0]), (block_b, digests[1])):
        path = os.path.join(blocks, digest[:2], digest[2:4], digest)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(blob)

    legacy = {
        "version": 1,
        "capacity_bytes": 32,
        "chunk_size": 16,
        "next_seq": 2,
        "backups": [
            {
                "id": "legacy-id-a",
                "filename": "a.sql",
                "size": 16,
                "chunk_size": 16,
                "created_at": "2026-01-01T00:00:00+00:00",
                "seq": 0,
                "blocks": [[digests[0], 16]],
            },
            {
                "id": "legacy-id-b",
                "filename": None,
                "size": 16,
                "chunk_size": 16,
                "created_at": "2026-01-02T00:00:00+00:00",
                "seq": 1,
                "blocks": [[digests[1], 16]],
            },
        ],
    }
    with open(snapshot, "w", encoding="utf-8") as fh:
        json.dump(legacy, fh)
    with open(bak, "w", encoding="utf-8") as fh:
        json.dump(legacy, fh)

    app = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app) as client:
        # Original ids keep serving the original bytes.
        dl = await client.get("/backups/legacy-id-a/download")
        assert dl.status_code == 200
        assert dl.content == block_a
        dl = await client.get("/backups/legacy-id-b/download")
        assert dl.content == block_b

        listing = (await client.get("/backups")).json()["backups"]
        assert [item["id"] for item in listing] == [
            "legacy-id-a",
            "legacy-id-b",
        ]

        # Rotation continues in the original intake order: oldest (a) goes.
        r = await upload(client, b"C" * 16)
        assert r.status_code == 201
        assert r.json()["evicted_backup_ids"] == ["legacy-id-a"]
        assert r.json()["seq"] == 2  # sequence continues after next_seq=2
        assert (
            await client.get("/backups/legacy-id-a/download")
        ).status_code == 404

    # On-disk format is now v2 and the legacy backup copy is gone.
    with open(snapshot, encoding="utf-8") as fh:
        migrated = json.load(fh)
    assert migrated["version"] == 2
    assert not os.path.exists(bak)


@pytest.mark.asyncio
async def test_journal_commit_failure_keeps_precommit_manifest(tmp_path):
    """When the manifest commit fails, both before and after restart the
    pre-commit manifest is what serves restores."""
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        first = (await upload(client, b"Q" * 16)).json()

        store = app.state.store
        real_append = store._append_journal_sync

        def fail_append(_entry):
            raise OSError("simulated journal failure")

        store._append_journal_sync = fail_append
        resp = await upload(client, b"R" * 16)
        assert resp.status_code == 500
        store._append_journal_sync = real_append

        # In-memory state was never published...
        assert (await client.get("/backups")).json()["backups"][0]["id"] == first["id"]
        dl = await client.get(f"/backups/{first['id']}/download")
        assert dl.content == b"Q" * 16

    # ...and the durable manifest is equally untouched after restart.
    app2 = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app2) as client:
        listing = (await client.get("/backups")).json()["backups"]
        assert [item["id"] for item in listing] == [first["id"]]
        dl = await client.get(f"/backups/{first['id']}/download")
        assert dl.content == b"Q" * 16
        # Placed-but-uncommitted block files are reclaimed on startup.
        assert count_block_files(str(tmp_path)) == 1


@pytest.mark.asyncio
async def test_successful_upload_survives_immediate_exit_and_eviction_is_durable(
    tmp_path,
):
    app = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app) as client:
        a = (await upload(client, b"A" * 16)).json()
        b = (await upload(client, b"B" * 16)).json()
        c = (await upload(client, b"C" * 16)).json()
        assert c["evicted_backup_ids"] == [a["id"]]

    # Process exits right after the success response; a fresh process starts.
    app2 = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app2) as client:
        dl = await client.get(f"/backups/{c['id']}/download")
        assert dl.status_code == 200
        assert dl.content == b"C" * 16
        dl = await client.get(f"/backups/{b['id']}/download")
        assert dl.content == b"B" * 16
        # The evicted backup stays refused, and its unreferenced block is gone.
        assert (
            await client.get(f"/backups/{a['id']}/download")
        ).status_code == 404
        assert count_block_files(str(tmp_path)) == 2


@pytest.mark.asyncio
async def test_torn_and_corrupt_journal_tail_is_truncated_on_restart(tmp_path):
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        a = (await upload(client, b"A" * 16)).json()
        b = (await upload(client, b"B" * 16)).json()

    base, snapshot, journal, _bak = _paths(tmp_path)

    # A partial append (no newline, bad checksum) from a crash mid-write.
    with open(journal, "ab") as fh:
        fh.write(b'{"sha256": "deadbeef", "payload": {"incomplete":')
    # And a fully written but tampered record after it.
    tampered = _read_journal(base)
    assert tampered  # at least the B commit is journaled
    bad_line = json.dumps(
        {"sha256": "0" * 64, "payload": {"seq": 999, "added": {}, "evicted": []}}
    ).encode()
    with open(journal, "ab") as fh:
        fh.write(bad_line + b"\n")

    app2 = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app2) as client:
        ids = [
            item["id"]
            for item in (await client.get("/backups")).json()["backups"]
        ]
        assert ids == [a["id"], b["id"]]
        for bid in ids:
            assert (await client.get(f"/backups/{bid}/download")).status_code == 200

        # The bad tail has been physically truncated; new commits chain on.
        remaining = _read_journal(base)
        assert all("incomplete" not in json.dumps(e) for e in remaining)
        c = (await upload(client, b"C" * 16)).json()
        assert c["seq"] == 2
        assert (await client.get(f"/backups/{c['id']}/download")).status_code == 200


@pytest.mark.asyncio
async def test_manual_compaction_folds_journal_into_snapshot(tmp_path):
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        ids = [(await upload(client, bytes([i]) * 16)).json()["id"] for i in range(3)]
        store = app.state.store
        assert store.manifest_stats()["journal_bytes"] > 0

        resp = await client.post("/storage/compact")
        assert resp.status_code == 200
        stats = resp.json()
        assert stats["journal_bytes"] == 0
        assert stats["snapshot_bytes"] > 0

        with open(os.path.join(str(tmp_path), MANIFEST_NAME), encoding="utf-8") as fh:
            snap = json.load(fh)
        assert snap["version"] == 2
        assert [item["id"] for item in snap["backups"]] == ids

    # The compacted snapshot alone restores the full state, no journal needed.
    app2 = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app2) as client:
        listing = (await client.get("/backups")).json()["backups"]
        assert [item["id"] for item in listing] == ids


@pytest.mark.asyncio
async def test_restart_cleans_unreferenced_blocks_left_by_crash(tmp_path):
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        bid = (await upload(client, b"X" * 16)).json()["id"]

    # Simulate blocks placed by a commit whose journal append never landed.
    stray = os.path.join(str(tmp_path), "blocks", "ca", "fe", "cafebabe")
    os.makedirs(os.path.dirname(stray), exist_ok=True)
    with open(stray, "wb") as fh:
        fh.write(b"stray")

    app2 = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app2) as client:
        assert not os.path.exists(stray)
        assert (await client.get(f"/backups/{bid}/download")).content == b"X" * 16
        assert count_block_files(str(tmp_path)) == 1


@pytest.mark.asyncio
async def test_restart_does_not_rewrite_manifest_and_eviction_replay_drops_refs(
    tmp_path,
):
    """Startup must leave the recovered manifest byte-identical (no full
    rewrite), and replaying eviction deltas must release block references."""
    app = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app) as client:
        a = (await upload(client, b"A" * 16)).json()
        await upload(client, b"B" * 16)
        c = await upload(client, b"C" * 16)  # evicts A
        assert c.json()["evicted_backup_ids"] == [a["id"]]

    base, snapshot, journal, _bak = _paths(tmp_path)
    with open(snapshot, "rb") as fh:
        snap_bytes = fh.read()
    with open(journal, "rb") as fh:
        journal_bytes = fh.read()

    app2 = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app2) as client:
        store = app2.state.store
        # The evicted block must not linger as a reference after replay.
        assert a["id"] not in store._backups
        assert (await client.get(f"/backups/{a['id']}/download")).status_code == 404
        assert count_block_files(base) == 2

    # Recovery read the manifest but did not rewrite either file.
    with open(snapshot, "rb") as fh:
        assert fh.read() == snap_bytes
    with open(journal, "rb") as fh:
        assert fh.read() == journal_bytes


@pytest.mark.asyncio
async def test_crash_between_snapshot_and_journal_removal_recovers(tmp_path):
    """Simulate a death inside compaction: new snapshot published, folded
    journal left behind as an archive, live journal missing.  Startup must
    replay/skip the archive cleanly and still expose every committed backup."""
    base, snapshot, journal, _bak = _paths(tmp_path)
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        ids = [(await upload(client, bytes([i]) * 16)).json()["id"] for i in range(3)]

    store = app.state.store
    # Reproduce the exact mid-compaction on-disk state.
    store._write_snapshot_sync(store._snapshot_dict())
    os.replace(journal, os.path.join(base, "journal.ndjson.old"))
    assert not os.path.exists(journal)
    assert os.path.exists(os.path.join(base, "journal.ndjson.old"))

    app2 = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app2) as client:
        listing = (await client.get("/backups")).json()["backups"]
        assert [item["id"] for item in listing] == ids
        for bid in ids:
            assert (await client.get(f"/backups/{bid}/download")).status_code == 200
    # Startup consumed and removed the archive.
    assert not os.path.exists(os.path.join(base, "journal.ndjson.old"))

    # New commits chain onto the recovered sequence without a gap.
    async with make_async_client(app2) as client:
        r = await upload(client, b"Z" * 16)
        assert r.status_code == 201
        assert r.json()["seq"] == 3
    app3 = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app3) as client:
        listing = (await client.get("/backups")).json()["backups"]
        assert [item["id"] for item in listing] == ids + [r.json()["id"]]


@pytest.mark.asyncio
async def test_store_level_recovery_roundtrip_with_sequence_chain(tmp_path):
    store = BackupStore(str(tmp_path), capacity_bytes=64, chunk_size=16)
    await store.startup()
    for i in range(4):
        await _feed(store, bytes([i]) * 16)
    assert store._seq == 4
    assert store._journal_seq == 4  # seq counts every committed round

    store2 = BackupStore(str(tmp_path), capacity_bytes=64, chunk_size=16)
    await store2.startup()
    assert store2._journal_seq == 4
    assert store2._seq == 4
    assert store2.list_backups()[0]["seq"] == 0

    result = await _feed(store2, b"Z" * 16)
    assert result["seq"] == 4
    entries = _read_journal(str(tmp_path))
    assert entries[-1]["payload"]["seq"] == 5
