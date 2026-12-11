"""Run with python -m unittest tests.test_snapshot_safety."""
import io
import json
import os
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import Mock, patch

from src.minecraft_manager import MinecraftManager
from src.sync_engine import SyncEngine


class SnapshotSafety(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.engine = SyncEngine(temp.name)
        self.world = self.engine.runtime_dir / "world"
        self.world.mkdir()
        self.region = self.world / "region.mca"
        self.region.write_bytes(b"world" * 10000)
        self.properties = self.engine.runtime_dir / "server.properties"
        self.properties.write_text("level-name=world")
        with patch.dict(os.environ, MINERELAY_TEST_MODE="1"):
            self.manager = MinecraftManager(self.engine, Mock())

    def push(self, **kwargs):
        return self.engine.push_world_from_runtime(create_backup=False, **kwargs)

    def test_local_backup_does_not_republish_unchanged_delta_chain(self):
        self.push()
        self.properties.write_text("motd=changed")
        previous = self.push()
        self.assertEqual(previous["mode"], "delta")
        paths = list(self.engine.snapshots_dir.rglob("*"))
        before = {p: p.stat().st_mtime_ns for p in paths if p.is_file()}
        result = self.engine.push_world_from_runtime(backup_scope="local")
        self.assertEqual(result["uploadedBytes"], 0)
        self.assertEqual(result["snapshotSeq"], previous["snapshotSeq"])
        self.assertEqual(before, {p: p.stat().st_mtime_ns for p in paths if p.is_file()})
        with zipfile.ZipFile(next(self.engine.local_backups_dir.glob("*.zip"))) as archive:
            self.assertEqual(archive.read("server.properties"), b"motd=changed")

    def test_partial_scan_is_never_published(self):
        self.push()
        before = self.engine.sync_manifest_path.read_bytes()
        with patch.object(self.engine, "_fast_file_sha256", side_effect=PermissionError):
            with self.assertRaises(PermissionError):
                self.push()
        self.assertEqual(self.engine.sync_manifest_path.read_bytes(), before)

    def test_blocked_cloud_rename_keeps_previous_archive(self):
        self.push()
        path = self.engine.latest_snapshot_path
        before = path.read_bytes()
        with patch("os.replace", side_effect=PermissionError), patch("time.sleep"):
            with self.assertRaises(PermissionError):
                self.engine._move_or_copy_to_cloud(self.region, path)
        self.assertEqual(path.read_bytes(), before)

    def test_invalid_manifest_cannot_revert_to_base(self):
        self.push()
        self.properties.write_text("motd=newer")
        self.push()
        self.engine.sync_manifest_path.write_text("{")
        with self.assertRaises(RuntimeError):
            self.engine.pull_world_to_runtime(strict=True)
        self.assertEqual(self.properties.read_text(), "motd=newer")

    def test_partial_delta_index_cannot_delete_local_files(self):
        self.push()
        self.properties.write_text("motd=changed")
        self.push()
        manifest = self.engine._read_sync_manifest()
        index = json.loads(self.engine.file_index_path.read_bytes())
        del index["files"]["world/region.mca"]
        self.engine.file_index_path.write_text(json.dumps(index))
        manifest["fileIndexSha256"] = self.engine._sha256_file(self.engine.file_index_path)
        with self.assertRaisesRegex(ValueError, "file count"):
            self.engine._apply_incremental_pull(self.engine.latest_snapshot_path, manifest)
        self.assertTrue(self.region.is_file())

    def test_changed_manifest_aborts_pull_before_runtime_mutation(self):
        self.push()
        manifest = self.engine._read_sync_manifest()
        self.region.write_bytes(b"local")
        with patch.object(self.engine, "_read_sync_manifest", return_value={"snapshotSeq": 99}):
            with self.assertRaisesRegex(RuntimeError, "changed during pull"):
                self.engine._apply_incremental_pull(self.engine.latest_snapshot_path, manifest)
        self.assertEqual(self.region.read_bytes(), b"local")

    def test_interrupted_publication_restores_missing_index(self):
        self.push()
        index = self.engine.file_index_path.read_bytes()
        self.properties.write_text("motd=uncommitted")
        with patch.object(self.engine, "_write_sync_manifest", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.push()
        self.engine.file_index_path.unlink()
        recovered = SyncEngine(str(self.engine.base_data_dir))
        self.assertEqual(recovered.file_index_path.read_bytes(), index)

    def test_bad_member_hash_is_rejected_before_commit(self):
        self.push()
        idx = json.loads(self.engine.file_index_path.read_bytes())
        idx["files"]["world/region.mca"]["sha256"] = "0" * 64
        self.engine.file_index_path.write_text(json.dumps(idx))
        manifest = self.engine._read_sync_manifest()
        manifest["fileIndexSha256"] = self.engine._sha256_file(self.engine.file_index_path)
        self.region.write_bytes(b"local")
        with self.assertRaisesRegex(ValueError, "differs from index"):
            self.engine._apply_incremental_pull(self.engine.latest_snapshot_path, manifest)
        self.assertEqual(self.region.read_bytes(), b"local")

    def test_incomplete_rollback_keeps_originals(self):
        directory = self.engine.base_data_dir / "rollback"
        directory.mkdir()
        old = directory / "region.mca"
        self.region.rename(old)
        with patch.object(Path, "rename", side_effect=PermissionError):
            with self.assertRaisesRegex(RuntimeError, "rollback incomplete"):
                self.engine._rollback_pull(directory, [(old, self.region)], [])
        self.assertEqual(old.read_bytes(), b"world" * 10000)

    def test_compaction_failure_keeps_previous_deltas(self):
        self.push()
        self.properties.write_text("motd=changed")
        self.push()
        delta = next(self.engine.deltas_dir.glob("*.zip"))
        with patch.object(self.engine, "_write_sync_manifest", side_effect=OSError):
            with self.assertRaises(OSError):
                self.push(force_full=True)
        self.assertTrue(delta.is_file())

        self.engine.pull_world_to_runtime(strict=True)
        self.assertEqual(self.properties.read_text(), "motd=changed")

    def test_power_loss_during_publication_recovers_on_next_boot(self):
        self.push()
        self.properties.write_text("motd=committed")
        self.push()
        before = {p: p.read_bytes() for p in (self.engine.latest_snapshot_path, self.engine.file_index_path,
                                             self.engine.sync_manifest_path)}
        for full in (False, True):
            with self.subTest(full=full):
                self.properties.write_text("motd=uncommitted")
                with patch.object(self.engine, "_write_sync_manifest", side_effect=KeyboardInterrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        self.push(force_full=full)
                self.engine = SyncEngine(str(self.engine.base_data_dir))
                self.assertEqual(before, {p: p.read_bytes() for p in before})
                self.engine.pull_world_to_runtime(strict=True)
                self.assertEqual(self.properties.read_text(), "motd=committed")

    def test_recovery_is_local_and_survives_rotation(self):
        with patch.object(self.engine, "_ensure_shared_dirs", side_effect=OSError):
            backup = self.engine.save_recovery_backup()
        with patch.object(self.engine, "load_cluster_config", return_value=Mock(max_backups=1)):
            for i in range(3):
                (backup.parent / f"normal-{i}.zip").touch()
            self.engine._prune_old_backups(scope="local")
        with zipfile.ZipFile(backup) as archive:
            self.assertEqual(archive.read("world/region.mca"), self.region.read_bytes())
        self.assertFalse(self.engine.latest_snapshot_path.exists())

    def test_flush_timeout_resumes_saving_and_skips_snapshot(self):
        proc = Mock(stdin=io.StringIO())
        proc.poll.return_value = None
        self.manager.local_status = "running"
        self.manager._proc = proc
        with patch.object(self.manager._save_complete_event, "wait", return_value=False):
            with self.assertRaisesRegex(RuntimeError, "did not confirm"):
                self.manager.flush_and_backup_live_world("test", "tester")
        self.assertEqual(proc.stdin.getvalue().splitlines(), ["save-off", "save-all flush", "save-on"])
        self.assertFalse(self.engine.latest_snapshot_path.exists())

    def test_failed_pre_reset_backup_aborts_reset(self):
        with patch.object(self.engine, "push_world_from_runtime", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(RuntimeError, "safety backup failed"):
                self.manager.generate_new_world(backup_existing=True)
        self.assertTrue(self.region.is_file())

    def test_failed_reset_upload_restores_old_world_and_settings(self):
        original = self.properties.read_bytes()
        with patch.object(self.engine, "push_world_from_runtime", side_effect=OSError("offline")):
            with self.assertRaisesRegex(RuntimeError, "World reset cancelled"):
                self.manager.generate_new_world(backup_existing=False)
        self.assertEqual(self.region.read_bytes(), b"world" * 10000)
        self.assertEqual(self.properties.read_bytes(), original)

    def test_interrupted_session_survives_without_shared_lock(self):
        self.push()
        self.engine.session_path.write_text('{"epoch": "lost"}')
        self.region.write_bytes(b"unsynced")
        with self.assertRaisesRegex(RuntimeError, "Unfinished"):
            self.engine.pull_world_to_runtime(strict=True)
        with patch.object(self.manager, "_stop_any_runtime_java_processes", return_value=0):
            self.manager._recover_orphaned_session_on_boot()
        recovery = next(self.engine.local_backups_dir.glob("recovery-*.zip"))
        with zipfile.ZipFile(recovery) as archive:
            self.assertEqual(archive.read("world/region.mca"), b"unsynced")
        self.assertFalse(self.engine.session_path.exists())
        self.engine.pull_world_to_runtime(strict=True)
        self.assertEqual(self.region.read_bytes(), b"world" * 10000)

    def test_failed_local_recovery_keeps_pull_blocked(self):
        self.push()
        self.engine.session_path.touch()
        with patch.object(self.engine, "save_recovery_backup", side_effect=OSError("disk full")):
            self.manager._preserve_local_world("lock lost")
        self.assertFalse(self.engine.pull_world_to_runtime()["synced"])
        self.assertIn("disk full", self.manager.last_error)

    def test_snapshot_changed_during_packaging(self):
        self.push()
        manifest = self.engine._read_sync_manifest()
        self.region.write_bytes(b"unsynced")
        def changed():
            self.region.write_bytes(b"other content")
        with self.assertRaisesRegex(RuntimeError, "File changed"):
            self.push(on_staging_complete=changed)
        self.assertEqual(manifest, self.engine._read_sync_manifest())

    def test_failed_stop_retries_before_releasing_lock(self):
        from src.models import HostLock
        self.push()
        self.region.write_bytes(b"pending")
        lock = HostLock(is_locked=True, machine_id=self.engine.local_config.machine_id,
                        lock_epoch="retry", status="sync_failed")
        with patch.object(self.manager, "_stop_any_runtime_java_processes", return_value=0), \
                patch.object(self.manager, "get_status_summary", return_value={}), \
                patch.object(self.engine, "get_lock", return_value=lock), \
                patch.object(self.engine, "release_lock") as release:
            with patch.object(self.engine, "push_world_from_runtime", side_effect=OSError("offline")):
                self.manager.stop_hosting()
                release.assert_not_called()
            self.manager.stop_hosting()
            release.assert_called_once()
            self.assertEqual(release.call_args.kwargs["expected_snapshot_seq"], 2)
        self.assertEqual(self.manager.last_error, "")

    def test_delta_region_round_trip(self):
        self.push()
        changed = b"changed" + bytes(45000)
        self.region.write_bytes(changed)
        out = self.push()
        self.assertEqual(out["mode"], "delta")
        self.assertLess(out["uploadedBytes"], len(changed))
        self.region.unlink()
        self.engine.pull_world_to_runtime(strict=True)
        self.assertEqual(self.region.read_bytes(), changed)


if __name__ == "__main__":
    unittest.main()
