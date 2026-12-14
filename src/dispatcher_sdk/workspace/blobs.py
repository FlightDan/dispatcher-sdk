"""Content-addressed Artifact Blob Store (`.sdk/blobs/<sha256[:2]>/<sha256>`)."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import tempfile
from typing import Any

from ..workflows.contracts import ArtifactHandle, ContractError, TriadBoundaryError, _guess_media_type
from ._blob_catalog import BlobCatalog, publication
from ._paths import normalize_relative_path, resolve_confined_file


def _reuse_valid_blob(dest: Path, expected_sha256: str, expected_size: int) -> bool:
    try:
        st = dest.lstat()
    except FileNotFoundError:
        return False
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode) or st.st_size != expected_size:
        return False
    hasher = hashlib.sha256()
    try:
        with open(dest, "rb") as reader:
            while True:
                chunk = reader.read(65536)
                if not chunk:
                    break
                hasher.update(chunk)
    except OSError:
        return False
    if hasher.hexdigest() != expected_sha256:
        return False
    if os.name == "nt" and st.st_mode & stat.S_IWRITE:
        os.chmod(dest, 0o444)
    return True


def _install_blob(staged: Path, dest: Path, digest: str, size: int) -> None:
    if _reuse_valid_blob(dest, digest, size):
        staged.unlink()
        return
    if os.name == "nt" and dest.is_file() and not dest.is_symlink():
        os.chmod(dest, stat.S_IWRITE)
    os.chmod(staged, 0o444)
    try:
        os.replace(staged, dest)
    except OSError:
        if os.name == "nt":
            os.chmod(staged, stat.S_IWRITE)
            if dest.is_file() and not dest.is_symlink():
                os.chmod(dest, 0o444)
        raise


class BlobStore:
    """Immutable content-addressed storage for declared text and binary Artifacts."""

    def __init__(self, root: str | Path, *, publication_owner: str | None = None) -> None:
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.catalog = BlobCatalog(self.root)
        self.publication_owner = publication_owner

    def blob_path(self, sha256: str) -> Path:
        if (
            not isinstance(sha256, str)
            or len(sha256) != 64
            or any(ch not in "0123456789abcdef" for ch in sha256)
        ):
            raise ContractError(f"invalid artifact sha256 digest: {sha256!r}")
        return self.root / sha256[:2] / sha256

    def exists(self, sha256: str) -> bool:
        path = self.blob_path(sha256)
        return path.is_file() and not path.is_symlink()

    def put_bytes(
        self,
        data: bytes,
        *,
        name: str,
        media_type: str | None = None,
        source_path: str | None = None,
        kind: str = "file",
    ) -> ArtifactHandle:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("blob data must be bytes-like")
        raw = bytes(data)
        digest = hashlib.sha256(raw).hexdigest()
        dest = self.blob_path(digest)
        with self.catalog.installing(digest, self.publication_owner or publication.get()):
            dest.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
            if not _reuse_valid_blob(dest, digest, len(raw)):
                fd, tmp_name = tempfile.mkstemp(prefix=".tmp-", dir=str(dest.parent))
                tmp_path = Path(tmp_name)
                try:
                    with os.fdopen(fd, "wb") as stream:
                        stream.write(raw)
                        stream.flush()
                        os.fsync(stream.fileno())
                    _install_blob(tmp_path, dest, digest, len(raw))
                except BaseException:
                    tmp_path.unlink(missing_ok=True)
                    raise
        return ArtifactHandle(
            name=name,
            sha256=digest,
            size_bytes=len(raw),
            media_type=media_type or _guess_media_type(source_path, kind),
            source_path=source_path,
            kind=kind,
            _blob_store=self,
        )

    def put_text(
        self,
        text: str,
        *,
        name: str,
        encoding: str = "utf-8",
        media_type: str = "text/plain; charset=utf-8",
        source_path: str | None = None,
    ) -> ArtifactHandle:
        if not isinstance(text, str):
            raise TypeError("text artifact must be str")
        return self.put_bytes(
            text.encode(encoding),
            name=name,
            media_type=media_type,
            source_path=source_path,
            kind="text",
        )

    def put_json(
        self,
        value: Any,
        *,
        name: str,
        source_path: str | None = None,
    ) -> ArtifactHandle:
        encoded = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2)
        return self.put_bytes(
            encoded.encode("utf-8"),
            name=name,
            media_type="application/json",
            source_path=source_path,
            kind="json",
        )

    def put_file(
        self,
        src_path: str | Path,
        *,
        name: str,
        media_type: str | None = None,
        source_path: str | None = None,
        kind: str = "file",
    ) -> ArtifactHandle:
        path = Path(src_path)
        st = path.lstat()
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            raise TriadBoundaryError(f"artifact source must be a regular non-symlink file: {src_path}")
        hasher = hashlib.sha256()
        size = 0
        shard_dir = self.root / "_staging"
        shard_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd, tmp_name = tempfile.mkstemp(prefix=".stage-", dir=str(shard_dir))
        tmp_path = Path(tmp_name)
        try:
            with open(path, "rb") as reader, os.fdopen(fd, "wb") as writer:
                while True:
                    chunk = reader.read(65536)
                    if not chunk:
                        break
                    hasher.update(chunk)
                    writer.write(chunk)
                    size += len(chunk)
                writer.flush()
                os.fsync(writer.fileno())
            digest = hasher.hexdigest()
            dest = self.blob_path(digest)
            with self.catalog.installing(digest, self.publication_owner or publication.get()):
                dest.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
                _install_blob(tmp_path, dest, digest, size)
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise
        rel = source_path if source_path is not None else path.name
        return ArtifactHandle(
            name=name,
            sha256=digest,
            size_bytes=size,
            media_type=media_type or _guess_media_type(rel, kind),
            source_path=rel,
            kind=kind,
            _blob_store=self,
        )

    def get_bytes(self, handle: ArtifactHandle | str) -> bytes:
        sha = handle.sha256 if isinstance(handle, ArtifactHandle) else handle
        path = self.blob_path(sha)
        if path.is_symlink() or not path.is_file():
            raise ContractError(f"missing or invalid blob {sha!r}")
        raw = path.read_bytes()
        actual = hashlib.sha256(raw).hexdigest()
        if actual != sha:
            raise ContractError(f"blob integrity check failed for {sha!r}: got {actual!r}")
        return raw

    def get_text(self, handle: ArtifactHandle | str, *, encoding: str = "utf-8") -> str:
        return self.get_bytes(handle).decode(encoding)

    def get_json(self, handle: ArtifactHandle | str) -> Any:
        return json.loads(self.get_text(handle, encoding="utf-8"))

    def materialize(
        self,
        handle: ArtifactHandle,
        dest_path: str | Path,
        *,
        workspace_root: Path | None = None,
        read_only: bool = True,
    ) -> Path:
        src = self.blob_path(handle.sha256)
        if not src.is_file() or src.is_symlink():
            raise ContractError(f"cannot materialize missing blob {handle.sha256!r}")
        hasher = hashlib.sha256()
        with open(src, "rb") as reader:
            while True:
                chunk = reader.read(65536)
                if not chunk:
                    break
                hasher.update(chunk)
        actual = hasher.hexdigest()
        if actual != handle.sha256:
            raise ContractError(f"blob integrity check failed for {handle.sha256!r}: got {actual!r}")
        target = Path(dest_path)
        if workspace_root is not None:
            rel = normalize_relative_path(
                target.as_posix() if not target.is_absolute() else target.relative_to(workspace_root).as_posix()
            )
            target = resolve_confined_file(workspace_root, rel)
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists() or target.is_symlink():
            if os.name == "nt" and not target.is_symlink():
                try:
                    os.chmod(target, stat.S_IWRITE)
                except OSError:
                    pass
            target.unlink()
        shutil.copyfile(src, target)
        if os.name != "nt":
            os.chmod(target, 0o444 if read_only else 0o644)
        elif read_only:
            os.chmod(target, 0o444)
        return target

    def offline_maintenance(self) -> AbstractContextManager[None]:
        """Hold exclusive access while computing the live set and collecting."""
        return self.catalog.access(offline=True)

    def gc(self, live_sha256s: set[str]) -> int:
        if not self.catalog.offline_owned():
            raise ContractError("collect the live set inside offline_maintenance() before calling gc")
        return self._collect(lambda: live_sha256s)

    def _collect(self, read_references: Callable[[], set[str]]) -> int:
        with self.catalog.collecting() as pinned:
            return self._remove_unreferenced(read_references() | pinned)

    def _remove_unreferenced(self, live_sha256s: set[str]) -> int:
        removed = 0
        for entry in list(self.root.iterdir()):
            if len(entry.name) != 2 or entry.is_symlink() or not entry.is_dir():
                continue
            for blob in list(entry.iterdir()):
                if blob.is_symlink() or not blob.is_file():
                    continue
                if len(blob.name) == 64 and blob.name not in live_sha256s:
                    if os.name == "nt":
                        try:
                            os.chmod(blob, 0o600)
                        except OSError:
                            pass
                    blob.unlink(missing_ok=True)
                    (self.root / "_inputs" / blob.name).unlink(missing_ok=True)
                    removed += 1
            try:
                if not any(entry.iterdir()):
                    entry.rmdir()
            except OSError:
                pass
        return removed


__all__ = ["BlobStore"]
