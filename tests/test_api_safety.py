"""
Focused API safety regression suite for src/server.py covering:
  1. Clock-skew-aware remote host lock enforcement across all mutating endpoints.
  2. Fencing / lost-lock overwrite race prevention during live hosting.
  3. Unsaved local world ('sync_failed') protection against cloud pull clobbering
     during backup creation and idle mutations.
  4. Lifecycle / sync lock serialization (sync-dir, update/apply, backup, restore, force-unlock).
  5. Prevention of unnecessary uploads & cloud writes (push-cloud 'all' string coercion,
     no-op / machineName-only PUT /api/admin/settings, pre-validation before port change,
     lock-order safety on serverPort change, same-dir /api/setup/sync-dir cache retention,
     and skipping version-check cluster-config writes during active remote hosting).
  6. Unsafe backup guards (path traversal rejection across restore/push-cloud/delete/download
     and active cloud-transfer protection on cloud backup prune/delete).

Runs strictly inside isolated temporary directories (MINERELAY_TEST_MODE=1).
"""

import os
import sys
import time
import zipfile
import tempfile
import threading
from pathlib import Path
from typing import Any, Dict, List, Tuple
from unittest.mock import patch

os.environ["MINERELAY_TEST_MODE"] = "1"

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.models import HostLock
from tests.verify_all import InMemoryHTTPClient


def _init_cluster(tmp_root: Path) -> Tuple[InMemoryHTTPClient, str, InMemoryHTTPClient, str, Path]:
    shared_dir = tmp_root / "shared"
    admin_dir = tmp_root / "admin_data"
    member_dir = tmp_root / "member_data"
    shared_dir.mkdir(parents=True, exist_ok=True)
    admin_dir.mkdir(parents=True, exist_ok=True)
    member_dir.mkdir(parents=True, exist_ok=True)

    pc_admin = InMemoryHTTPClient(str(admin_dir))
    st, init_res = pc_admin.request(
        "POST",
        "/api/setup/init",
        body={
            "serverName": "SafetyTestSMP",
            "adminUsername": "AdminOne",
            "machineName": "PC-Admin",
            "sharedSyncDir": str(shared_dir),
        },
    )
    assert st == 200, f"init failed: {st} {init_res}"
    admin_token = init_res["token"]

    st, mem_res = pc_admin.request(
        "POST",
        "/api/admin/accounts",
        token=admin_token,
        body={"username": "MemberTwo"},
    )
    assert st == 201, f"create member failed: {st} {mem_res}"
    member_pk = mem_res["generatedPasskey"]

    pc_member = InMemoryHTTPClient(str(member_dir))
    st, _ = pc_member.request(
        "POST",
        "/api/setup/sync-dir",
        body={"sharedSyncDir": str(shared_dir), "machineName": "PC-Member"},
    )
    assert st == 200
    st, login_res = pc_member.request("POST", "/api/auth/login", body={"passkey": member_pk})
    assert st == 200
    member_token = login_res["token"]
    return pc_admin, admin_token, pc_member, member_token, shared_dir


def test_1_clock_skew_remote_lock_blocks_mutations(tmp_root: Path) -> None:
    print("\n[Test 1] Clock-skew remote host lock blocks mutating endpoints...")
    pc_a, admin_token, pc_b, _mem_token, _shared = _init_cluster(tmp_root / "t1")

    # Seed a cloud and local backup before remote host locks
    world_dir = pc_a.ctx.mc_manager.runtime_dir / "world"
    world_dir.mkdir(parents=True, exist_ok=True)
    (world_dir / "level.dat").write_bytes(b"CLOCK-SKEW-BASE")
    st, bk_res = pc_a.request("POST", "/api/admin/backups", token=admin_token, body={"label": "skewbase", "scope": "cloud"})
    assert st == 200, bk_res
    cloud_bk = bk_res["result"]["backupFile"]
    st, _ = pc_a.request("POST", "/api/admin/backups", token=admin_token, body={"label": "skewloc", "scope": "local"})
    assert st == 200
    local_bk = next(b["name"] for b in pc_a.ctx.sync_engine.list_backups() if b["location"] == "local")

    # Simulate PC B hosting with a system clock 500s behind PC A (so lock.is_actively_locked() is False,
    # while SyncEngine observed PC B's heartbeat advancing -> _is_lock_effectively_active() is True!)
    now = time.time()
    skewed_hb_1 = now - 510.0
    skewed_hb_2 = now - 495.0
    remote_epoch = f"skew-ep-{int(now)}"
    skewed_lock = HostLock(
        is_locked=True,
        host_user_id="member-b",
        host_username="MemberTwo",
        host_role="member",
        machine_id=pc_b.ctx.sync_engine.local_config.machine_id,
        machine_name="PC-Member",
        started_at=skewed_hb_1,
        last_heartbeat=skewed_hb_1,
        status="running",
        lock_epoch=remote_epoch,
    )
    pc_b.ctx.sync_engine._write_lock_bundle(skewed_lock, include_session=True, fsync=True)
    # First observation registers initial heartbeat
    _ = pc_a.ctx.sync_engine.get_lock()
    # Second observation sees heartbeat advance by +15s -> marks remote lock effectively active despite clock skew
    skewed_lock.last_heartbeat = skewed_hb_2
    pc_b.ctx.sync_engine._write_lock_bundle(skewed_lock, include_session=True, fsync=True)
    observed = pc_a.ctx.sync_engine.get_lock()
    assert skewed_lock.is_actively_locked() is False, "Expected raw skewed_lock.is_actively_locked() to be False under clock skew"
    assert pc_a.ctx.sync_engine._is_lock_effectively_active(skewed_lock) is True, (
        "Expected _is_lock_effectively_active() to be True after observing heartbeat progression"
    )
    assert pc_a.ctx.sync_engine._is_lock_effectively_active(observed) is True

    blocked = [
        ("POST", "/api/admin/backups", {"label": "blocked", "scope": "cloud"}),
        ("POST", "/api/admin/backups/restore", {"name": cloud_bk, "location": "cloud"}),
        ("POST", "/api/admin/backups/prune-cloud", {"keep": 0}),
        ("POST", "/api/admin/backups/push-cloud", {"name": local_bk}),
        ("DELETE", f"/api/admin/backups/{cloud_bk}?location=cloud", None),
        ("PUT", "/api/admin/settings", {"serverPort": 25579}),
        ("PUT", "/api/admin/properties", {"properties": {"motd": "blocked"}}),
        ("PUT", "/api/admin/gamerules", {"gamerules": {"keepInventory": True}}),
        ("POST", "/api/admin/console", {"command": "list"}),
        ("POST", "/api/admin/world/reset", {"mode": "random", "backupExisting": False}),
        ("POST", "/api/admin/files/write", {"path": "notes.txt", "content": "nope"}),
        ("POST", "/api/admin/plugins/toggle", {"filename": "dummy.jar"}),
        ("POST", "/api/server/restart", None),
        ("POST", "/api/server/sync-now", None),
    ]
    for method, ep, payload in blocked:
        st_b, res_b = pc_a.request(method, ep, token=admin_token, body=payload)
        assert st_b == 409 and res_b.get("code") == "HOST_LOCK_CONFLICT", (
            f"Clock-skew remote lock failed to block {method} {ep}: got {st_b} {res_b}"
        )

    # Clean up remote lock
    pc_a.ctx.sync_engine.force_unlock()
    print("  [OK] All 14 mutating endpoints honored clock-skew-aware remote host lock (409).")


def test_2_fencing_lost_lock_cannot_overwrite_cloud_snapshot(tmp_root: Path) -> None:
    print("\n[Test 2] Lost lock / fencing window blocks live backup, restart, sync-now, push-cloud & world reset...")
    pc_a, admin_token, _pc_b, _mem_token, _shared = _init_cluster(tmp_root / "t2")
    world_dir = pc_a.ctx.mc_manager.runtime_dir / "world"
    world_dir.mkdir(parents=True, exist_ok=True)
    (world_dir / "level.dat").write_bytes(b"ORIGINAL-WORLD")

    st, start_res = pc_a.request("POST", "/api/server/start", token=admin_token)
    assert st == 200 and start_res["localStatus"] == "running"

    # Push initial snapshot while owning lock
    st, sync1 = pc_a.request("POST", "/api/server/sync-now", token=admin_token)
    assert st == 200 and sync1["result"]["pushed"] is True
    seq_before = int(pc_a.ctx.sync_engine._read_sync_manifest()["snapshotSeq"])

    # Create a local backup before losing lock so push-cloud has a real target
    st, _ = pc_a.request("POST", "/api/admin/backups", token=admin_token, body={"label": "preloss", "scope": "local"})
    assert st == 200
    local_bk = next(b["name"] for b in pc_a.ctx.sync_engine.list_backups() if b["location"] == "local")

    # Simulate heartbeat detecting lock loss (clearing _owns_active_lock and _active_lock_epoch)
    # BEFORE _fence_worker has finished setting local_status = "idle"
    (world_dir / "rogue_edit.txt").write_text("MUST-NOT-OVERWRITE-CLOUD", encoding="utf-8")
    with pc_a.ctx.sync_engine._lock_mutex:
        pc_a.ctx.sync_engine._owns_active_lock = False
        pc_a.ctx.sync_engine._active_lock_epoch = ""

    for method, ep, payload in (
        ("POST", "/api/admin/backups", {"label": "rogue", "scope": "cloud"}),
        ("POST", "/api/server/sync-now", None),
        ("POST", "/api/server/restart", None),
        ("POST", "/api/admin/backups/push-cloud", {"name": local_bk}),
        ("POST", "/api/admin/world/reset", {"mode": "random", "backupExisting": False}),
    ):
        st_f, res_f = pc_a.request(method, ep, token=admin_token, body=payload)
        assert st_f == 409 and res_f.get("code") == "HOST_LOCK_CONFLICT", (
            f"Expected 409 HOST_LOCK_CONFLICT after lock loss on {method} {ep}, got {st_f} {res_f}"
        )

    # Verify cloud manifest seq did NOT advance!
    seq_after = int(pc_a.ctx.sync_engine._read_sync_manifest()["snapshotSeq"])
    assert seq_after == seq_before, f"Rogue fenced host advanced cloud snapshotSeq ({seq_before} -> {seq_after})!"

    # Restore clean idle state
    pc_a.ctx.mc_manager.local_status = "idle"
    pc_a.ctx.mc_manager._reached_running = False
    pc_a.ctx.sync_engine.force_unlock()
    print("  [OK] Fenced/lost-lock host blocked from overwriting cloud snapshot across all live endpoints.")


def test_3_sync_failed_unsaved_local_world_is_never_clobbered(tmp_root: Path) -> None:
    print("\n[Test 3] Unsaved 'sync_failed' local world protected from cloud pull during backup & idle edits...")
    pc_a, admin_token, pc_b, _mem_token, _shared = _init_cluster(tmp_root / "t3")
    se_a = pc_a.ctx.sync_engine

    # Seed cloud with v1 world
    world_dir = se_a.runtime_dir / "world"
    world_dir.mkdir(parents=True, exist_ok=True)
    (world_dir / "progress.txt").write_text("cloud-v1", encoding="utf-8")
    push1 = se_a.push_world_from_runtime(create_backup=True, backup_label="v1", host_username="AdminOne", backup_scope="cloud")
    assert push1["pushed"] is True
    v1_bk = push1["backupFile"]

    # Simulate a local session whose stop-sync failed:
    # - local runtime has newer unsaved world progress
    # - host-lock is held by THIS machine with status='sync_failed'
    # - local_status is 'idle'
    # - cloud snapshot mtime/seq differs from local sync state so ensure_runtime_synced_when_idle WOULD pull v1!
    (world_dir / "progress.txt").write_text("CRITICAL-UNSAVED-SESSION-DATA", encoding="utf-8")
    admin_user = pc_a.ctx.auth_service.require_auth(admin_token)
    se_a.acquire_lock(admin_user, mc_version="Paper 26.3", initial_status="sync_failed")
    se_a._last_synced_manifest_seq = 0  # Force ensure_runtime_synced_when_idle to want a pull if called!

    # Idle destructive/config mutations MUST be blocked with 409 so they don't pull cloud-v1 over local runtime!
    other_dir = tmp_root / "t3_other_shared"
    other_dir.mkdir(parents=True, exist_ok=True)
    for method, ep, payload in (
        ("PUT", "/api/admin/properties", {"properties": {"motd": "Danger"}}),
        ("POST", "/api/admin/files/write", {"path": "test.txt", "content": "x"}),
        ("POST", "/api/admin/backups/restore", {"name": v1_bk, "location": "cloud"}),
        ("POST", "/api/admin/backups/prune-cloud", {"keep": 0}),
        ("DELETE", f"/api/admin/backups/{v1_bk}?location=cloud", None),
        ("POST", "/api/setup/sync-dir", {"sharedSyncDir": str(other_dir)}),
    ):
        st_blk, res_blk = pc_a.request(method, ep, token=admin_token, body=payload)
        assert st_blk == 409 and res_blk.get("code") == "HOST_LOCK_CONFLICT", (
            f"Expected 409 during local sync_failed on {method} {ep}, got {st_blk} {res_blk}"
        )
    assert (world_dir / "progress.txt").read_text(encoding="utf-8") == "CRITICAL-UNSAVED-SESSION-DATA"

    # Creating a safety LOCAL backup MUST NOT call ensure_runtime_synced_when_idle, and MUST preserve unsaved data!
    pull_called = []
    orig_ensure = se_a.ensure_runtime_synced_when_idle

    def spy_ensure(*args, **kwargs):
        pull_called.append(True)
        return orig_ensure(*args, **kwargs)

    se_a.ensure_runtime_synced_when_idle = spy_ensure
    try:
        st_bk, res_bk = pc_a.request(
            "POST",
            "/api/admin/backups",
            token=admin_token,
            body={"label": "rescue_local", "scope": "local"},
        )
        assert st_bk == 200, f"Safety backup failed during sync_failed: {st_bk} {res_bk}"
        assert not pull_called, "POST /api/admin/backups pulled cloud snapshot over unsaved sync_failed local runtime!"
        assert se_a._read_sync_manifest()["snapshotSeq"] == push1["snapshotSeq"], "Local rescue published to Drive"
        assert (world_dir / "progress.txt").read_text(encoding="utf-8") == "CRITICAL-UNSAVED-SESSION-DATA"
        local_zips = list(se_a.local_backups_dir.glob("*rescue_local*.zip"))
        assert len(local_zips) == 1
        with zipfile.ZipFile(local_zips[0], "r") as zf:
            saved_text = zf.read("world/progress.txt").decode("utf-8")
        assert saved_text == "CRITICAL-UNSAVED-SESSION-DATA", f"Backup captured wrong data: {saved_text!r}"
    finally:
        se_a.ensure_runtime_synced_when_idle = orig_ensure
        se_a.force_unlock()
    print("  [OK] Unsaved 'sync_failed' world preserved during rescue backup and protected from idle mutations.")


def test_4_lifecycle_serialization_and_validation_order(tmp_root: Path) -> None:
    print("\n[Test 4] Lifecycle/sync lock contention guards & validation before cloud pull...")
    pc_a, admin_token, _pc_b, _mem_token, shared_dir = _init_cluster(tmp_root / "t4")
    se_a = pc_a.ctx.sync_engine

    # 4.1 Invalid backup scope must fail with 400 BEFORE calling ensure_runtime_synced_when_idle
    pull_called = []
    orig_ensure = se_a.ensure_runtime_synced_when_idle
    se_a.ensure_runtime_synced_when_idle = lambda *a, **kw: pull_called.append(True)
    try:
        st_bad, _ = pc_a.request("POST", "/api/admin/backups", token=admin_token, body={"label": "x", "scope": "invalid"})
        assert st_bad == 400
        assert not pull_called, "ensure_runtime_synced_when_idle ran before validating backup scope!"
    finally:
        se_a.ensure_runtime_synced_when_idle = orig_ensure

    # 4.2 While another thread holds _lifecycle_lock, /api/setup/sync-dir, /api/setup/init, /api/app/update/apply fail fast
    lock_held = threading.Event()
    release_lock = threading.Event()

    def hold_lifecycle():
        with pc_a.ctx.mc_manager._lifecycle_lock:
            lock_held.set()
            release_lock.wait(timeout=5.0)

    t = threading.Thread(target=hold_lifecycle, daemon=True)
    t.start()
    assert lock_held.wait(timeout=2.0)
    try:
        st_sd, res_sd = pc_a.request("POST", "/api/setup/sync-dir", body={"sharedSyncDir": str(shared_dir)})
        assert st_sd == 400, f"Expected 400 for sync-dir during held lifecycle lock, got {st_sd} {res_sd}"

        st_in, res_in = pc_a.request("POST", "/api/setup/init", body={"adminUsername": "X", "sharedSyncDir": str(tmp_root / 't4_new')})
        assert st_in == 409, f"Expected 409 for setup/init during held lifecycle lock, got {st_in} {res_in}"

        st_up, res_up = pc_a.request("POST", "/api/app/update/apply", body={})
        assert st_up == 409 and res_up.get("code") == "HOST_LOCK_CONFLICT", (
            f"Expected 409 for update/apply during held lifecycle lock, got {st_up} {res_up}"
        )
    finally:
        release_lock.set()
        t.join(timeout=3.0)

    # 4.3 While another thread holds _sync_mutex, /api/setup/sync-dir and /api/app/update/apply reject cleanly
    sync_held = threading.Event()
    release_sync = threading.Event()

    def hold_sync():
        with se_a._sync_mutex:
            sync_held.set()
            release_sync.wait(timeout=5.0)

    t2 = threading.Thread(target=hold_sync, daemon=True)
    t2.start()
    assert sync_held.wait(timeout=2.0)
    try:
        st_sd2, _ = pc_a.request("POST", "/api/setup/sync-dir", body={"sharedSyncDir": str(shared_dir)})
        assert st_sd2 == 400, f"Expected 400 for sync-dir during held _sync_mutex, got {st_sd2}"

        st_up2, res_up2 = pc_a.request("POST", "/api/app/update/apply", body={})
        assert st_up2 == 409 and res_up2.get("code") == "HOST_LOCK_CONFLICT", (
            f"Expected 409 for update/apply during held _sync_mutex, got {st_up2} {res_up2}"
        )
    finally:
        release_sync.set()
        t2.join(timeout=3.0)

    # 4.4 /api/setup/init rejects UNC path
    st_unc, res_unc = pc_a.request("POST", "/api/setup/init", body={"adminUsername": "A", "sharedSyncDir": "\\\\server\\share\\mc"})
    assert st_unc == 400 and "UNC" in res_unc.get("error", ""), f"Expected 400 UNC error, got {st_unc} {res_unc}"
    print("  [OK] Lifecycle/sync lock contention guards and pre-validation verified.")


def test_5_prevent_unnecessary_uploads_and_cloud_writes(tmp_root: Path) -> None:
    print("\n[Test 5] Unnecessary cloud uploads & writes prevention...")
    pc_a, admin_token, pc_b, _mem_token, shared_dir = _init_cluster(tmp_root / "t5")
    se_a = pc_a.ctx.sync_engine

    # 5.1 push-cloud {"all": "false"} must NOT coerce to True and upload every local backup!
    world_dir = se_a.runtime_dir / "world"
    world_dir.mkdir(parents=True, exist_ok=True)
    (world_dir / "marker.txt").write_text("v1", encoding="utf-8")
    st, _ = pc_a.request("POST", "/api/admin/backups", token=admin_token, body={"label": "one", "scope": "local"})
    assert st == 200
    time.sleep(0.05)
    (world_dir / "marker.txt").write_text("v2", encoding="utf-8")
    st, _ = pc_a.request("POST", "/api/admin/backups", token=admin_token, body={"label": "two", "scope": "local"})
    assert st == 200
    local_bks = sorted(b["name"] for b in se_a.list_backups() if b["location"] == "local")
    assert len(local_bks) == 2

    # {"all": "false"} without name -> 400 (NOT push all!)
    st_bad_all, _ = pc_a.request("POST", "/api/admin/backups/push-cloud", token=admin_token, body={"all": "false"})
    assert st_bad_all == 400, f"Expected 400 for all='false' without name, got {st_bad_all}"
    assert list(se_a.backups_dir.glob("*.zip")) == [], "all='false' unexpectedly uploaded local backups!"

    # {"all": "false", "name": local_bks[0]} -> uploads ONLY local_bks[0], NOT local_bks[1]
    st_one, res_one = pc_a.request(
        "POST",
        "/api/admin/backups/push-cloud",
        token=admin_token,
        body={"all": "false", "name": local_bks[0]},
    )
    assert st_one == 200, res_one
    assert res_one["result"]["pushed"] == [local_bks[0]]
    assert (se_a.backups_dir / local_bks[0]).exists()
    assert not (se_a.backups_dir / local_bks[1]).exists(), "all='false' leaked second local backup to Shared Drive!"

    # 5.2 PUT /api/admin/settings: machineName-only and no-op saves do NOT rewrite shared cluster-config.json
    save_calls: List[int] = []
    orig_save_cfg = se_a.save_cluster_config

    def spy_save_cfg(cfg):
        save_calls.append(1)
        return orig_save_cfg(cfg)

    se_a.save_cluster_config = spy_save_cfg
    try:
        st_mn, _ = pc_a.request("PUT", "/api/admin/settings", token=admin_token, body={"machineName": "PC-Admin-Renamed"})
        assert st_mn == 200
        assert len(save_calls) == 0, "machineName-only update unnecessarily rewrote shared cluster-config.json!"

        st_noop, _ = pc_a.request("PUT", "/api/admin/settings", token=admin_token, body={"serverName": "SafetyTestSMP"})
        assert st_noop == 200
        assert len(save_calls) == 0, "No-op settings update unnecessarily rewrote shared cluster-config.json!"

        # 5.3 Invalid maxBackups alongside serverPort change must fail with 400 BEFORE touching server.properties / cloud!
        prop_calls: List[Dict[str, Any]] = []
        orig_upd_props = pc_a.ctx.mc_manager.update_server_properties

        def spy_upd_props(updates, *a, **kw):
            prop_calls.append(dict(updates))
            return orig_upd_props(updates, *a, **kw)

        pc_a.ctx.mc_manager.update_server_properties = spy_upd_props
        try:
            st_inv, _ = pc_a.request(
                "PUT",
                "/api/admin/settings",
                token=admin_token,
                body={"serverPort": 25577, "maxBackups": "not-an-int"},
            )
            assert st_inv == 400
            assert len(prop_calls) == 0, "Invalid settings payload mutated server.properties before failing validation!"
            assert len(save_calls) == 0

            # 5.4 Valid serverPort change calls update_server_properties WITHOUT holding _config_mutex (deadlock safety)
            held_config_during_props: List[bool] = []

            def lock_check_upd_props(updates, *a, **kw):
                # Probe from a helper thread whether _config_mutex is currently held
                acquired_other = []
                def _probe():
                    got = pc_a.ctx.auth_service._config_mutex.acquire(blocking=False)
                    acquired_other.append(got)
                    if got:
                        pc_a.ctx.auth_service._config_mutex.release()
                pt = threading.Thread(target=_probe)
                pt.start()
                pt.join(timeout=2.0)
                held_config_during_props.append(not acquired_other[0])
                return orig_upd_props(updates, *a, **kw)

            pc_a.ctx.mc_manager.update_server_properties = lock_check_upd_props
            st_port, res_port = pc_a.request(
                "PUT",
                "/api/admin/settings",
                token=admin_token,
                body={"serverPort": 25577},
            )
            assert st_port == 200, res_port
            assert res_port["cluster"]["serverPort"] == 25577
            assert held_config_during_props == [False], (
                "_config_mutex was held while calling update_server_properties (AB-BA deadlock risk)!"
            )
        finally:
            pc_a.ctx.mc_manager.update_server_properties = orig_upd_props
    finally:
        se_a.save_cluster_config = orig_save_cfg

    # 5.5 POST /api/setup/sync-dir with the EXACT same folder must NOT wipe sync state / file hash cache
    se_a.push_world_from_runtime(create_backup=False, host_username="AdminOne", backup_scope="none")
    sig_before = se_a._last_synced_snapshot_sig
    seq_before = se_a._last_synced_manifest_seq
    hashes_before = len(se_a._file_hash_cache)
    assert seq_before > 0 and hashes_before > 0

    st_same, _ = pc_a.request(
        "POST",
        "/api/setup/sync-dir",
        body={"sharedSyncDir": str(shared_dir), "machineName": "PC-Admin-SameDir"},
    )
    assert st_same == 200
    assert se_a._last_synced_snapshot_sig == sig_before, "Same-dir sync-dir wiped _last_synced_snapshot_sig!"
    assert se_a._last_synced_manifest_seq == seq_before, "Same-dir sync-dir wiped _last_synced_manifest_seq!"
    assert len(se_a._file_hash_cache) == hashes_before, "Same-dir sync-dir wiped _file_hash_cache!"

    # Switching to a genuinely different dir DOES reset sync state
    other_dir = tmp_root / "t5_other"
    other_dir.mkdir(parents=True, exist_ok=True)
    st_diff, _ = pc_a.request("POST", "/api/setup/sync-dir", body={"sharedSyncDir": str(other_dir)})
    assert st_diff == 200
    assert se_a._last_synced_manifest_seq == 0 and se_a._last_synced_snapshot_sig == (0.0, -1, "")

    # Switch back & verify get_version_check skips cluster-config write during active remote hosting
    st_back, _ = pc_a.request("POST", "/api/setup/sync-dir", body={"sharedSyncDir": str(shared_dir)})
    assert st_back == 200
    remote_lk = HostLock(
        is_locked=True,
        host_user_id="member-b",
        host_username="MemberTwo",
        host_role="member",
        machine_id=pc_b.ctx.sync_engine.local_config.machine_id,
        machine_name="PC-Member",
        started_at=time.time(),
        last_heartbeat=time.time(),
        status="running",
        lock_epoch="vc-remote-ep",
    )
    pc_b.ctx.sync_engine._write_lock_bundle(remote_lk, include_session=True, fsync=True)
    vc_writes: List[int] = []
    orig_save_cfg2 = se_a.save_cluster_config
    se_a.save_cluster_config = lambda c: (vc_writes.append(1), orig_save_cfg2(c))[1]
    old_test_mode = os.environ.get("MINERELAY_TEST_MODE")
    try:
        os.environ["MINERELAY_TEST_MODE"] = "0"
        pc_a.ctx._cluster_version_recorded = ""
        with patch("src.server.check_latest_minerelay_release", return_value={
            "currentVersion": "9.9.9",
            "latestVersion": "9.9.9",
            "isOutdated": False,
        }):
            pc_a.ctx.get_version_check(force=False, trigger_download=False)
        assert len(vc_writes) == 0, "get_version_check wrote cluster-config.json while remote host was active!"
    finally:
        if old_test_mode is None:
            os.environ.pop("MINERELAY_TEST_MODE", None)
        else:
            os.environ["MINERELAY_TEST_MODE"] = old_test_mode
        se_a.save_cluster_config = orig_save_cfg2
        se_a.force_unlock()
    print("  [OK] All unnecessary upload & cloud-write guards verified.")


def test_6_unsafe_backup_traversal_and_cloud_transfer_guards(tmp_root: Path) -> None:
    print("\n[Test 6] Backup path-traversal rejection & active cloud-transfer protection...")
    pc_a, admin_token, _pc_b, _mem_token, shared_dir = _init_cluster(tmp_root / "t6")
    se_a = pc_a.ctx.sync_engine

    world_dir = se_a.runtime_dir / "world"
    world_dir.mkdir(parents=True, exist_ok=True)
    (world_dir / "marker.txt").write_text("safe-v1", encoding="utf-8")

    st, r_cld = pc_a.request("POST", "/api/admin/backups", token=admin_token, body={"label": "safecld", "scope": "cloud"})
    assert st == 200
    cloud_bk = r_cld["result"]["backupFile"]

    st, _ = pc_a.request("POST", "/api/admin/backups", token=admin_token, body={"label": "safeloc", "scope": "local"})
    assert st == 200
    local_bk = next(b["name"] for b in se_a.list_backups() if b["location"] == "local")

    # 6.1 Traversal payloads referencing an existing backup basename MUST be rejected with 400 (NOT stripped & acted on!)
    bad_names = [f"../{cloud_bk}", f"sub/{cloud_bk}", f"..\\{local_bk}", "not_a_zip.txt", f"{cloud_bk}\x00.zip"]
    for bad in bad_names:
        st1, _ = pc_a.request("POST", "/api/admin/backups/restore", token=admin_token, body={"name": bad})
        assert st1 == 400, f"restore accepted unsafe backup name {bad!r}: {st1}"
        st2, _ = pc_a.request("POST", "/api/admin/backups/push-cloud", token=admin_token, body={"name": bad})
        assert st2 == 400, f"push-cloud accepted unsafe backup name {bad!r}: {st2}"

    st3, _ = pc_a.request("DELETE", f"/api/admin/backups/..%2F{cloud_bk}?location=cloud", token=admin_token)
    assert st3 == 400, f"DELETE accepted traversal backup name: {st3}"
    assert (se_a.backups_dir / cloud_bk).exists(), "Traversal DELETE actually deleted the cloud backup!"

    st4, _ = pc_a.request("GET", f"/api/admin/backups/download?name=..%2F{cloud_bk}&location=cloud", token=admin_token)
    assert st4 == 400, f"download accepted traversal backup name: {st4}"

    # 6.2 Active cloud transfer blocks cloud prune & cloud delete, while STILL allowing local backup delete
    dl_marker = shared_dir / ".tmp.drivedownload"
    dl_marker.mkdir(parents=True, exist_ok=True)
    part_file = dl_marker / "syncing.part"
    part_file.write_bytes(b"X" * 4096)
    try:
        st_pr, res_pr = pc_a.request("POST", "/api/admin/backups/prune-cloud", token=admin_token, body={"keep": 0})
        assert st_pr == 400, f"Expected 400 blocking prune-cloud during active Drive transfer, got {st_pr} {res_pr}"
        assert (se_a.backups_dir / cloud_bk).exists(), "Cloud backup deleted during active Drive transfer!"

        st_dc, res_dc = pc_a.request("DELETE", f"/api/admin/backups/{cloud_bk}?location=cloud", token=admin_token)
        assert st_dc == 400, f"Expected 400 blocking cloud backup delete during active Drive transfer, got {st_dc} {res_dc}"
        assert (se_a.backups_dir / cloud_bk).exists()

        # Local backup deletion does not touch Shared Drive and remains allowed!
        st_dl, res_dl = pc_a.request("DELETE", f"/api/admin/backups/{local_bk}?location=local", token=admin_token)
        assert st_dl == 200, f"Local backup delete should succeed during cloud transfer, got {st_dl} {res_dl}"
        assert not (se_a.local_backups_dir / local_bk).exists()
    finally:
        part_file.unlink(missing_ok=True)
        dl_marker.rmdir()

    print("  [OK] Backup traversal rejection and active cloud-transfer guards verified.")


def run_all() -> None:
    print("=" * 64)
    print("  MineRelay API Safety & Race Regression Suite (src/server.py)")
    print("=" * 64)
    with tempfile.TemporaryDirectory(prefix="minerelay_api_safety_") as td:
        tmp_root = Path(td)
        test_1_clock_skew_remote_lock_blocks_mutations(tmp_root)
        test_2_fencing_lost_lock_cannot_overwrite_cloud_snapshot(tmp_root)
        test_3_sync_failed_unsaved_local_world_is_never_clobbered(tmp_root)
        test_4_lifecycle_serialization_and_validation_order(tmp_root)
        test_5_prevent_unnecessary_uploads_and_cloud_writes(tmp_root)
        test_6_unsafe_backup_traversal_and_cloud_transfer_guards(tmp_root)
    print("\nALL API SAFETY TESTS PASSED SUCCESSFULLY!")


if __name__ == "__main__":
    run_all()
