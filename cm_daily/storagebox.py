"""Bulk simulator queue transport over mounted Hetzner Storage Box (with SFTP fallback)."""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import pathlib
import posixpath
import shutil
import stat
import time

IO_BUFFER_BYTES = 4 * 1024 * 1024


def _sha256_file(path: pathlib.Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


class MountedStorageBox:
    """Queue transport writing directly to a mounted Storage Box directory."""

    def __init__(self, queue_dir: str | pathlib.Path):
        self.root = pathlib.Path(queue_dir).resolve()
        if not self.root.is_dir():
            raise FileNotFoundError(f"Storage Box queue directory does not exist: {self.root}")

    def _result_dir(self, remote_filename: str) -> pathlib.Path:
        return self.root / "results" / remote_filename

    def submit_file(self, local_path: pathlib.Path, remote_filename: str, expected_sha256: str) -> None:
        target = self.root / remote_filename
        status_file = self._result_dir(remote_filename) / "status.json"
        if status_file.exists() or target.exists():
            return
        partial = self.root / f"{remote_filename}.partial"
        with local_path.open("rb") as src, partial.open("wb") as dst:
            shutil.copyfileobj(src, dst, IO_BUFFER_BYTES)
            dst.flush()
            os.fsync(dst.fileno())
        if _sha256_file(partial) != expected_sha256:
            partial.unlink(missing_ok=True)
            raise RuntimeError(f"Mounted Storage Box write hash mismatch for {remote_filename}")
        partial.replace(target)

    def read_status(self, remote_filename: str) -> dict | None:
        path = self._result_dir(remote_filename) / "status.json"
        if not path.exists():
            return None
        return json.loads(path.read_text(encoding="utf-8"))

    def download_result(self, remote_filename: str, destination: pathlib.Path, expected_sha256: str) -> None:
        source = self._result_dir(remote_filename) / "result.sqlite.gz"
        destination = pathlib.Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        partial = destination.with_name(f"{destination.name}.partial")
        with source.open("rb") as src, partial.open("wb") as dst:
            shutil.copyfileobj(src, dst, IO_BUFFER_BYTES)
            dst.flush()
            os.fsync(dst.fileno())
        if _sha256_file(partial) != expected_sha256:
            partial.unlink(missing_ok=True)
            raise OSError("Downloaded result SHA-256 mismatch")
        partial.replace(destination)

    def fetch_worker_log(self, remote_filename: str, destination: pathlib.Path) -> bool:
        src = self._result_dir(remote_filename) / "worker.log"
        if not src.is_file():
            return False
        shutil.copy2(src, destination)
        return True

    def cleanup_job(self, remote_filename: str, expected_sha256: str, owned_prefix: str) -> None:
        if not remote_filename.startswith(owned_prefix) or "/" in remote_filename or ".." in remote_filename:
            raise AssertionError(f"Unowned remote job name: {remote_filename!r}")
        folder = self._result_dir(remote_filename)
        if folder.exists():
            status_path = folder / "status.json"
            status = json.loads(status_path.read_text(encoding="utf-8"))
            if status.get("state") != "done" or status.get("name") != remote_filename or status.get("input_sha256") != expected_sha256:
                raise AssertionError(f"Refusing cleanup of unverified remote job {remote_filename}")
            entries = list(folder.iterdir())
            for entry in entries:
                if entry.name not in ("status.json", "worker.log", "result.sqlite.gz") or entry.is_symlink() or not entry.is_file():
                    raise AssertionError(f"Unexpected file {entry} in remote job directory; refusing cleanup")
            # Remove status.json last so interrupted cleanup remains verifiable.
            for entry in sorted(entries, key=lambda p: p.name == "status.json"):
                entry.unlink()
            folder.rmdir()
        for stray in (self.root / remote_filename, self.root / f"{remote_filename}.partial"):
            if stray.exists():
                stray.unlink()


class SftpStorageBox:
    """Fallback queue transport over Paramiko SFTP (when no CIFS mount is configured)."""

    def __init__(self):
        self.base = os.environ["STORAGEBOX_SFTP_DIRECTORY"].rstrip("/")
        if not self.base or posixpath.normpath(self.base) in ("/", "."):
            raise AssertionError("Unsafe STORAGEBOX_SFTP_DIRECTORY")

    @contextlib.contextmanager
    def _sftp(self):
        import paramiko

        client = paramiko.SSHClient()
        known_hosts = os.environ.get("CM_STORAGEBOX_KNOWN_HOSTS") or os.environ["CM20_STORAGEBOX_KNOWN_HOSTS"]
        client.load_host_keys(known_hosts)
        client.set_missing_host_key_policy(paramiko.RejectPolicy())
        opts = dict(
            hostname=os.environ["STORAGEBOX_SFTP_HOST"],
            port=int(os.environ.get("STORAGEBOX_SFTP_PORT", "23")),
            username=os.environ["STORAGEBOX_SFTP_USER"],
            timeout=30,
            banner_timeout=30,
            auth_timeout=30,
            look_for_keys=False,
            allow_agent=False,
        )
        key_path = os.environ.get("STORAGEBOX_SFTP_PRIVATE_KEY_PATH")
        if key_path:
            opts["key_filename"] = key_path
        else:
            opts["password"] = os.environ["STORAGEBOX_SFTP_PASSWORD"]
        try:
            client.connect(**opts)
            with client.open_sftp() as sftp:
                yield sftp
        finally:
            client.close()

    @staticmethod
    def _exists(sftp, path: str) -> bool:
        try:
            sftp.stat(path)
            return True
        except FileNotFoundError:
            return False

    def submit_file(self, local_path: pathlib.Path, remote_filename: str, expected_sha256: str) -> None:
        folder = posixpath.join(self.base, "results", remote_filename)
        target = posixpath.join(self.base, remote_filename)
        with self._sftp() as sftp:
            if self._exists(sftp, folder + "/status.json") or self._exists(sftp, target):
                return
            partial = target + ".partial"
            sftp.put(str(local_path), partial)
            if sftp.stat(partial).st_size != local_path.stat().st_size:
                raise IOError("Uploaded SFTP size mismatch")
            h = hashlib.sha256()
            with sftp.open(partial, "rb") as f:
                while chunk := f.read(1024 * 1024):
                    h.update(chunk)
            if h.hexdigest() != expected_sha256:
                raise AssertionError("Uploaded input hash mismatch")
            sftp.rename(partial, target)

    def read_status(self, remote_filename: str) -> dict | None:
        folder = posixpath.join(self.base, "results", remote_filename)
        with self._sftp() as sftp:
            try:
                with sftp.open(folder + "/status.json", "rb") as f:
                    return json.loads(f.read(1024 * 1024))
            except FileNotFoundError:
                return None

    def download_result(self, remote_filename: str, destination: pathlib.Path, expected_sha256: str, attempts: int = 12) -> None:
        remote_path = posixpath.join(self.base, "results", remote_filename, "result.sqlite.gz")
        destination = pathlib.Path(destination)
        partial = destination.with_name(destination.name + ".partial")
        destination.parent.mkdir(parents=True, exist_ok=True)
        remote_size = None
        for attempt in range(1, attempts + 1):
            try:
                with self._sftp() as sftp:
                    size = sftp.stat(remote_path).st_size
                    if remote_size is None:
                        remote_size = size
                    elif size != remote_size:
                        raise RuntimeError("Remote result size changed during download")
                    offset = partial.stat().st_size if partial.exists() else 0
                    if offset > size:
                        partial.unlink()
                        offset = 0
                    if offset < size:
                        with sftp.open(remote_path, "rb") as src, partial.open("ab") as out:
                            src.seek(offset)
                            while offset < size:
                                chunk = src.read(min(IO_BUFFER_BYTES, size - offset))
                                if not chunk:
                                    raise EOFError(f"Remote result ended at {offset} of {size} bytes")
                                out.write(chunk)
                                offset += len(chunk)
                        if partial.stat().st_size != size:
                            raise IOError("Downloaded result size mismatch")
                if _sha256_file(partial) != expected_sha256:
                    partial.unlink()
                    raise IOError("Downloaded result SHA-256 mismatch")
                partial.replace(destination)
                return
            except (KeyboardInterrupt, SystemExit):
                raise
            except Exception as error:
                if attempt == attempts:
                    raise
                print(json.dumps({"phase": "storagebox-download-retry", "attempt": attempt, "error": f"{type(error).__name__}: {error}"}), flush=True)
                time.sleep(min(2 ** (attempt - 1), 30))

    def fetch_worker_log(self, remote_filename: str, destination: pathlib.Path) -> bool:
        path = posixpath.join(self.base, "results", remote_filename, "worker.log")
        with self._sftp() as sftp:
            if not self._exists(sftp, path):
                return False
            sftp.get(path, str(destination))
            return True

    def cleanup_job(self, remote_filename: str, expected_sha256: str, owned_prefix: str) -> None:
        if not remote_filename.startswith(owned_prefix) or "/" in remote_filename or ".." in remote_filename:
            raise AssertionError(f"Unowned remote job: {remote_filename!r}")
        folder = posixpath.join(self.base, "results", remote_filename)
        with self._sftp() as sftp:
            if self._exists(sftp, folder):
                with sftp.open(folder + "/status.json", "rb") as f:
                    status = json.loads(f.read(1024 * 1024))
                if status.get("state") != "done" or status.get("name") != remote_filename or status.get("input_sha256") != expected_sha256:
                    raise AssertionError("Refusing cleanup of unverified remote job")
                entries = sftp.listdir_attr(folder)
                for e in entries:
                    if e.filename not in ("status.json", "worker.log", "result.sqlite.gz") or not stat.S_ISREG(e.st_mode):
                        raise AssertionError("Unexpected remote job contents; refusing cleanup")
                for e in sorted(entries, key=lambda e: e.filename == "status.json"):
                    sftp.remove(posixpath.join(folder, e.filename))
                sftp.rmdir(folder)
            for target in (posixpath.join(self.base, remote_filename), posixpath.join(self.base, remote_filename + ".partial")):
                if self._exists(sftp, target):
                    sftp.remove(target)


def get_storagebox() -> MountedStorageBox | SftpStorageBox:
    queue_dir = os.environ.get("STORAGEBOX_QUEUE_DIR", "").strip()
    if queue_dir:
        return MountedStorageBox(queue_dir)
    if os.environ.get("STORAGEBOX_SFTP_HOST", "").strip():
        return SftpStorageBox()
    raise RuntimeError("Configure STORAGEBOX_QUEUE_DIR (mounted) or STORAGEBOX_SFTP_HOST (SFTP)")
