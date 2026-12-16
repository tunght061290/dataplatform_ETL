"""SFTP adapter for timestamp-folder snapshot sources.

A snapshot source publishes one folder per delivery (named by its timestamp)
holding the data files of every table and, optionally, a metadata file that
declares their columns. The folders are read over SFTP — the subsystem every
OpenSSH server offers, Linux and Windows alike — so nothing on the source has
to run a shell or PowerShell. Files are streamed; CSV data is never copied to
the platform's filesystem. The host key is pinned by its SHA256 fingerprint
before any credential is sent.

(Until 2026-12-02 this enumerated and streamed through PowerShell, which tied
the feature to one Windows export host.)
"""
from __future__ import annotations

import base64
import hashlib
import io
import posixpath
import re
import stat
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Iterator, TextIO

import paramiko

# The canonical snapshot key, whatever the folder itself is called.
SNAPSHOT_KEY_FORMAT = "%Y%m%d_%H%M%S"
SNAPSHOT_RE = re.compile(r"^\d{8}_\d{6}$")


def sftp_path(path: str) -> str:
    """Normalise a configured path for SFTP: forward slashes, and a Windows
    drive path (`E:\\Exports\\X`, `E:/Exports/X`) in the `/E:/Exports/X` form Windows
    OpenSSH serves."""
    value = (path or "").replace("\\", "/")
    if re.match(r"^[A-Za-z]:/", value):
        value = "/" + value
    return value.rstrip("/") or "/"


def remote_join(base: str, *parts: str) -> str:
    return posixpath.join(sftp_path(base), *parts)


def folder_key(name: str, folder_format: str) -> str | None:
    """The canonical key (`YYYYMMDD_HHMMSS`) of a folder name, or None when the
    name does not follow the source's folder format."""
    try:
        return datetime.strptime(name, folder_format).strftime(SNAPSHOT_KEY_FORMAT)
    except ValueError:
        return None


def _fingerprint(key: paramiko.PKey) -> str:
    digest = hashlib.sha256(key.asbytes()).digest()
    return "SHA256:" + base64.b64encode(digest).decode("ascii").rstrip("=")


class _PinnedHostKeyPolicy(paramiko.MissingHostKeyPolicy):
    """Reject an unknown key before Paramiko sends authentication secrets."""

    def __init__(self, expected: str) -> None:
        self.expected = expected

    def missing_host_key(self, _client, _hostname, key: paramiko.PKey) -> None:
        actual = _fingerprint(key)
        if actual != self.expected:
            raise RuntimeError(
                "SSH host key không khớp fingerprint đã cấu hình "
                f"(expected={self.expected}, actual={actual})"
            )


@dataclass(frozen=True)
class RemoteFileState:
    name: str
    exists: bool
    size_bytes: int
    modified_ticks: int


class SnapshotRemote:
    """Authenticated, host-key-pinned SFTP session to a snapshot source."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        username: str,
        password: str,
        timeout: int = 30,
        expected_fingerprint: str,
    ) -> None:
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.timeout = timeout
        self.expected_fingerprint = expected_fingerprint
        self.client: paramiko.SSHClient | None = None
        self.sftp: paramiko.SFTPClient | None = None

    def __enter__(self) -> "SnapshotRemote":
        client = paramiko.SSHClient()
        # The custom policy checks the key during handshake, before password
        # authentication. No known_hosts file is written in the container.
        client.set_missing_host_key_policy(_PinnedHostKeyPolicy(self.expected_fingerprint))
        client.connect(
            hostname=self.host,
            port=self.port,
            username=self.username,
            password=self.password,
            timeout=self.timeout,
            banner_timeout=self.timeout,
            auth_timeout=self.timeout,
            look_for_keys=False,
            allow_agent=False,
        )
        transport = client.get_transport()
        key = transport.get_remote_server_key() if transport else None
        actual = _fingerprint(key) if key else ""
        if actual != self.expected_fingerprint:
            client.close()
            raise RuntimeError(
                "SSH host key không khớp fingerprint đã cấu hình "
                f"(expected={self.expected_fingerprint}, actual={actual or 'unknown'})"
            )
        try:
            sftp = client.open_sftp()
        except Exception as exc:
            client.close()
            raise RuntimeError(
                f"Máy nguồn {self.host}:{self.port} không mở được SFTP: {exc}"
            ) from exc
        sftp.get_channel().settimeout(self.timeout)
        self.client, self.sftp = client, sftp
        return self

    def __exit__(self, *_args) -> None:
        if self.sftp is not None:
            self.sftp.close()
            self.sftp = None
        if self.client is not None:
            self.client.close()
            self.client = None

    def _session(self) -> paramiko.SFTPClient:
        if self.sftp is None:
            raise RuntimeError("SFTP connection is not open")
        return self.sftp

    def list_snapshot_folders(self, remote_base: str, folder_format: str) -> dict[str, str]:
        """`{snapshot key: folder name}` of every folder named in the format."""
        found: dict[str, str] = {}
        try:
            entries = self._session().listdir_attr(sftp_path(remote_base))
        except OSError as exc:
            raise RuntimeError(f"Không đọc được thư mục nguồn {remote_base}: {exc}") from exc
        for entry in entries:
            if entry.st_mode is not None and not stat.S_ISDIR(entry.st_mode):
                continue
            key = folder_key(entry.filename, folder_format)
            if key:
                found[key] = entry.filename
        return dict(sorted(found.items()))

    def list_files(self, remote_folder: str, suffix: str) -> list[str]:
        """Names of the regular files in a folder ending with `suffix` (any case)."""
        names = []
        for entry in self._session().listdir_attr(sftp_path(remote_folder)):
            if entry.st_mode is not None and not stat.S_ISREG(entry.st_mode):
                continue
            if entry.filename.casefold().endswith(suffix.casefold()):
                names.append(entry.filename)
        return sorted(names)

    @contextmanager
    def open_text(self, remote_path: str, *, encoding: str = "utf-8-sig") -> Iterator[TextIO]:
        """Stream a remote file as text without local persistence."""
        handle = self._session().open(sftp_path(remote_path), "rb")
        handle.prefetch()
        stream = io.TextIOWrapper(handle, encoding=encoding, newline="")
        try:
            yield stream
        finally:
            stream.close()

    def read_text(
        self, remote_path: str, *, max_bytes: int = 16_000_000, encoding: str = "utf-8-sig",
    ) -> str:
        with self.open_text(remote_path, encoding=encoding) as stream:
            value = stream.read(max_bytes + 1)
        if len(value.encode("utf-8")) > max_bytes:
            raise RuntimeError(f"File metadata vượt giới hạn {max_bytes} bytes")
        return value

    def read_first_line(self, remote_path: str, *, encoding: str = "utf-8-sig") -> str:
        with self.open_text(remote_path, encoding=encoding) as stream:
            return stream.readline(1_000_000).rstrip("\r\n")

    def file_states(self, remote_folder: str, file_names: list[str]) -> dict[str, RemoteFileState]:
        """Size and modification time of each named file; one directory listing."""
        listing = {
            entry.filename: entry
            for entry in self._session().listdir_attr(sftp_path(remote_folder))
        }
        states: dict[str, RemoteFileState] = {}
        for name in file_names:
            entry = listing.get(name)
            if entry is None or (entry.st_mode is not None and not stat.S_ISREG(entry.st_mode)):
                states[name] = RemoteFileState(name, False, -1, -1)
            else:
                states[name] = RemoteFileState(
                    name, True, int(entry.st_size or 0), int(entry.st_mtime or 0)
                )
        return states


def assert_files_ready(
    names: list[str],
    first: dict[str, RemoteFileState],
    second: dict[str, RemoteFileState],
) -> None:
    problems: list[str] = []
    for name in names:
        before = first.get(name)
        after = second.get(name)
        if not before or not after or not before.exists or not after.exists:
            problems.append(f"thiếu {name}")
        elif after.size_bytes <= 0:
            problems.append(f"file rỗng {name}")
        elif before.size_bytes != after.size_bytes or before.modified_ticks != after.modified_ticks:
            problems.append(f"file đang thay đổi {name}")
    if problems:
        suffix = "; ".join(problems[:10])
        if len(problems) > 10:
            suffix += f"; và {len(problems) - 10} lỗi khác"
        raise RuntimeError(f"Snapshot chưa sẵn sàng: {suffix}")
