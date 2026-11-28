"""Minimal SSH adapter for Windows timestamp-folder export hosts.

The server exposes a Windows filesystem over OpenSSH.  PowerShell is used only
to enumerate folders/file metadata and to stream file bytes to stdout; CSV data
is never copied to the Data Platform filesystem.
"""
from __future__ import annotations

import base64
import csv
import hashlib
import io
import re
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Iterator, TextIO

import paramiko


SNAPSHOT_RE = re.compile(r"^\d{8}_\d{6}$")


def _ps_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _powershell(script: str) -> str:
    encoded = base64.b64encode(script.encode("utf-16le")).decode("ascii")
    return (
        "powershell -NoProfile -NonInteractive -ExecutionPolicy Bypass "
        f"-EncodedCommand {encoded}"
    )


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


class HrmRemote:
    """Authenticated, host-key-pinned connection to a Windows SSH source."""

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

    def __enter__(self) -> "HrmRemote":
        client = paramiko.SSHClient()
        # The custom policy checks the key during handshake, before password
        # authentication. No known_hosts file is written in the container.
        client.set_missing_host_key_policy(
            _PinnedHostKeyPolicy(self.expected_fingerprint)
        )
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
        self.client = client
        return self

    def __exit__(self, *_args) -> None:
        if self.client is not None:
            self.client.close()
            self.client = None

    def _exec(self, script: str, *, timeout: int | None = None):
        if self.client is None:
            raise RuntimeError("SSH connection is not open")
        return self.client.exec_command(
            _powershell(script), timeout=timeout or self.timeout
        )

    def run_text(self, script: str, *, timeout: int | None = None) -> str:
        _stdin, stdout, stderr = self._exec(script, timeout=timeout)
        payload = stdout.read()
        error = stderr.read().decode("utf-8", errors="replace").strip()
        status = stdout.channel.recv_exit_status()
        if status != 0:
            raise RuntimeError(f"Lệnh SSH {self.host}:{self.port} lỗi (rc={status}): {error}")
        return payload.decode("utf-8-sig", errors="replace")

    def list_snapshots(self, remote_base: str) -> list[str]:
        text = self.run_text(
            f"""
$ErrorActionPreference = 'Stop'
Get-ChildItem -LiteralPath {_ps_literal(remote_base)} -Directory |
  Select-Object -ExpandProperty Name
"""
        )
        return sorted(
            line.strip().lstrip("\ufeff")
            for line in text.splitlines()
            if SNAPSHOT_RE.fullmatch(line.strip().lstrip("\ufeff"))
        )

    @contextmanager
    def open_text(self, remote_path: str) -> Iterator[TextIO]:
        """Stream a remote file as UTF-8 text without local persistence."""
        script = f"""
$ErrorActionPreference = 'Stop'
$stream = [System.IO.File]::OpenRead({_ps_literal(remote_path)})
try {{
  $out = [Console]::OpenStandardOutput()
  $buffer = New-Object byte[] 1048576
  while (($count = $stream.Read($buffer, 0, $buffer.Length)) -gt 0) {{
    $out.Write($buffer, 0, $count)
  }}
}} finally {{ $stream.Close() }}
"""
        _stdin, stdout, stderr = self._exec(script, timeout=3600)
        stream = io.TextIOWrapper(stdout, encoding="utf-8-sig", newline="")
        try:
            yield stream
        except BaseException:
            stdout.channel.close()
            raise
        else:
            status = stdout.channel.recv_exit_status()
            error = stderr.read().decode("utf-8", errors="replace").strip()
            if status != 0:
                raise RuntimeError(
                    f"Không đọc được file trên SSH {self.host}:{self.port} (rc={status}): {error}"
                )
        finally:
            stream.close()

    def read_text(self, remote_path: str, *, max_bytes: int = 16_000_000) -> str:
        with self.open_text(remote_path) as stream:
            value = stream.read(max_bytes + 1)
        if len(value.encode("utf-8")) > max_bytes:
            raise RuntimeError(f"File metadata vượt giới hạn {max_bytes} bytes")
        return value

    def file_states(
        self, remote_folder: str, file_names: list[str]
    ) -> dict[str, RemoteFileState]:
        file_array = "@(" + ",".join(_ps_literal(x) for x in file_names) + ")"
        text = self.run_text(
            f"""
$ErrorActionPreference = 'Stop'
$base = {_ps_literal(remote_folder)}
$files = {file_array}
& {{
foreach ($name in $files) {{
  $path = Join-Path $base $name
  if (Test-Path -LiteralPath $path -PathType Leaf) {{
    $item = Get-Item -LiteralPath $path
    [PSCustomObject]@{{Name=$name; Exists=$true; Length=[Int64]$item.Length; Ticks=[Int64]$item.LastWriteTimeUtc.Ticks}}
  }} else {{
    [PSCustomObject]@{{Name=$name; Exists=$false; Length=[Int64]-1; Ticks=[Int64]-1}}
  }}
}}
}} | ConvertTo-Csv -NoTypeInformation
"""
        )
        states: dict[str, RemoteFileState] = {}
        for row in csv.DictReader(text.lstrip("\ufeff").splitlines()):
            name = row["Name"]
            states[name] = RemoteFileState(
                name=name,
                exists=row["Exists"].strip().lower() == "true",
                size_bytes=int(row["Length"]),
                modified_ticks=int(row["Ticks"]),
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
