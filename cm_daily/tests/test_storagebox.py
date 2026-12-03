import hashlib
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from storagebox import MountedStorageBox


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class MountedStorageBoxTests(unittest.TestCase):
    def test_submit_download_log_and_safe_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            queue = root / "queue"
            work = root / "work"
            queue.mkdir()
            work.mkdir()

            box = MountedStorageBox(queue)
            remote_name = "-umamoe-cm22-20261108-screen-abc123.sqlite.gz"
            input_bytes = b"fake-gzip-schedule-bytes"
            input_sha = _sha(input_bytes)
            local_input = work / remote_name
            local_input.write_bytes(input_bytes)

            with self.assertRaises(RuntimeError):
                box.submit_file(local_input, remote_name, "0" * 64)
            self.assertFalse((queue / f"{remote_name}.partial").exists())
            self.assertFalse((queue / remote_name).exists())

            box.submit_file(local_input, remote_name, input_sha)
            self.assertTrue((queue / remote_name).is_file())
            self.assertIsNone(box.read_status(remote_name))

            result_dir = queue / "results" / remote_name
            result_dir.mkdir(parents=True)
            result_bytes = b"fake-gzip-result-bytes"
            result_sha = _sha(result_bytes)
            (result_dir / "result.sqlite.gz").write_bytes(result_bytes)
            (result_dir / "worker.log").write_text("ok\n", encoding="utf-8")
            (result_dir / "status.json").write_text(
                json.dumps(
                    {
                        "name": remote_name,
                        "state": "done",
                        "input_sha256": input_sha,
                        "result_sha256": result_sha,
                        "races_completed": 100,
                    }
                ),
                encoding="utf-8",
            )

            status = box.read_status(remote_name)
            self.assertEqual(status["state"], "done")

            downloaded = work / "result.sqlite.gz"
            with self.assertRaises(OSError):
                box.download_result(remote_name, downloaded, "0" * 64)
            box.download_result(remote_name, downloaded, result_sha)
            self.assertEqual(downloaded.read_bytes(), result_bytes)

            log_dst = work / "worker.log"
            self.assertTrue(box.fetch_worker_log(remote_name, log_dst))
            self.assertEqual(log_dst.read_text(encoding="utf-8"), "ok\n")

            with self.assertRaises(AssertionError):
                box.cleanup_job(remote_name, input_sha, "-other-")

            stray = result_dir / "unexpected.txt"
            stray.write_text("nope", encoding="utf-8")
            with self.assertRaises(AssertionError):
                box.cleanup_job(remote_name, input_sha, "-umamoe-cm22-")
            stray.unlink()

            box.cleanup_job(remote_name, input_sha, "-umamoe-cm22-")
            self.assertFalse(result_dir.exists())
            self.assertFalse((queue / remote_name).exists())


if __name__ == "__main__":
    unittest.main()
