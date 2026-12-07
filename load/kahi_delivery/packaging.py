"""Archives, checksums, manifest and transfer of a Kahi delivery.

The transfer uses rsync over SSH with a service account whose key may only run
``rrsync -no-del <stage dir>`` on the stage host (see
``scripts/setup_airflow_stage_account.sh``): remote paths are relative to that directory
and nothing can be deleted there.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import shutil
import subprocess
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

log = logging.getLogger(__name__)

QUALITY_METRICS_FILE = "quality_metrics.json"
STAGE_HOST_ALIAS = "stage"


def stage_dir_for(reference_date: Any) -> str:
    """Default stage subdirectory of a release, e.g. ``run_11_2026``."""
    return f"run_{reference_date:%m_%Y}"


def mongo_uri_without_database(uri: str) -> str:
    """``uri`` without its default database: mongodump refuses ``--db`` plus a URI database."""
    parts = urlsplit(uri)
    return urlunsplit((parts.scheme, parts.netloc, "/", parts.query, parts.fragment))


def mongodump_command(
    mongodump: str, config_path: str, db_name: str, archive: Path, excluded: list[str]
) -> list[str]:
    """mongodump call; the URI goes in ``config_path`` so no password reaches the process list."""
    command = [
        mongodump,
        f"--config={config_path}",
        "--db",
        db_name,
        f"--archive={archive}",
        "--gzip",
    ]
    for collection in excluded:
        command.extend(["--excludeCollection", collection])
    return command


def _write_private(path: str, content: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(content)


def dump_database(mongo_uri: str, db_name: str, archive: Path, excluded: list[str]) -> None:
    """Gzipped mongodump archive of ``db_name`` without ``excluded``, checked with gzip -t."""
    mongodump, gzip = shutil.which("mongodump"), shutil.which("gzip")
    if not mongodump or not gzip:
        raise RuntimeError("mongodump and gzip must be installed")
    with tempfile.TemporaryDirectory(prefix="kahi_dump_") as workdir:
        config_path = os.path.join(workdir, "mongodump.yaml")
        _write_private(config_path, f"uri: {json.dumps(mongo_uri_without_database(mongo_uri))}\n")
        log.info("Dumping %s -> %s (excluded: %s)", db_name, archive, excluded or "-")
        subprocess.run(
            mongodump_command(mongodump, config_path, db_name, archive, excluded), check=True
        )
    if not archive.is_file() or archive.stat().st_size == 0:
        raise RuntimeError(f"Empty archive: {archive}")
    subprocess.run([gzip, "-t", str(archive)], check=True)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def write_checksums(delivery_dir: Path, archives: list[Path]) -> dict[str, str]:
    """``SHA256SUMS`` of the archives, in ``sha256sum -c`` format."""
    checksums = {archive.name: sha256(archive) for archive in archives}
    (delivery_dir / "SHA256SUMS").write_text(
        "".join(f"{digest}  {name}\n" for name, digest in sorted(checksums.items())),
        encoding="utf-8",
    )
    return checksums


def write_json(path: Path, data: Any) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def build_stage_ssh_config(
    *, host: str, user: str, port: int, key_path: str, known_hosts_path: str
) -> str:
    """OpenSSH client config for the stage host: key only, verified host key, no agent."""
    return (
        f"Host {STAGE_HOST_ALIAS}\n  HostName {host}\n  User {user}\n  Port {port}\n"
        f"  IdentityFile {key_path}\n"
        "  IdentitiesOnly yes\n"
        f"  UserKnownHostsFile {known_hosts_path}\n"
        "  GlobalKnownHostsFile /dev/null\n"
        "  StrictHostKeyChecking yes\n"
        "  BatchMode yes\n"
        "  ForwardAgent no\n"
        "  ServerAliveInterval 30\n"
        "  ServerAliveCountMax 4\n"
    )


@contextlib.contextmanager
def stage_ssh_config(conn: Any) -> Iterator[str]:
    """Path of a private SSH config for the stage connection; key files live only meanwhile."""
    extra = conn.extra_dejson
    for field in ("private_key", "known_hosts"):
        if not extra.get(field):
            raise ValueError(f"SSH connection {conn.conn_id!r} lacks extra.{field}")
    with tempfile.TemporaryDirectory(prefix="kahi_stage_") as workdir:
        key_path = os.path.join(workdir, "id_key")
        known_hosts_path = os.path.join(workdir, "known_hosts")
        config_path = os.path.join(workdir, "ssh_config")
        _write_private(key_path, extra["private_key"].strip() + "\n")
        _write_private(known_hosts_path, extra["known_hosts"].strip() + "\n")
        _write_private(
            config_path,
            build_stage_ssh_config(
                host=conn.host,
                user=conn.login,
                port=int(conn.port or 22),
                key_path=key_path,
                known_hosts_path=known_hosts_path,
            ),
        )
        yield config_path


def rsync_command(
    ssh_config_path: str, delivery_dir: Path, stage_dir: str, *, verify: bool = False
) -> list[str]:
    """rsync of ``delivery_dir`` into ``<stage root>/<stage_dir>/``.

    Without a trailing slash the directory itself is copied, and rsync creates the
    missing ``stage_dir`` (one level). ``verify`` compares content by checksum without
    copying: every differing file shows up as an itemized line.
    """
    command = ["rsync", "-rt", "-e", f"ssh -F {ssh_config_path}"]
    if verify:
        command += ["--checksum", "--dry-run", "--itemize-changes"]
    else:
        command += ["--partial", "--stats"]
    return [*command, str(delivery_dir), f"{STAGE_HOST_ALIAS}:{stage_dir.strip('/')}/"]


def differing_files(itemized_output: str) -> list[str]:
    """Files that ``rsync --itemize-changes`` would transfer (``<f``/``>f``/``cf`` lines)."""
    return [
        line.split(maxsplit=1)[-1]
        for line in itemized_output.splitlines()
        if len(line) > 1 and line[1] == "f"
    ]


def transfer_delivery(conn: Any, delivery_dir: Path, stage_dir: str) -> None:
    """Copy ``delivery_dir`` to the stage host and fail unless every file arrived intact."""
    with stage_ssh_config(conn) as config_path:
        log.info("rsync %s -> %s:%s/", delivery_dir, conn.host, stage_dir)
        copy = subprocess.run(
            rsync_command(config_path, delivery_dir, stage_dir),
            check=True,
            capture_output=True,
            text=True,
        )
        log.info("%s", copy.stdout.strip())
        check = subprocess.run(
            rsync_command(config_path, delivery_dir, stage_dir, verify=True),
            check=True,
            capture_output=True,
            text=True,
        )
    differing = differing_files(check.stdout)
    if differing:
        raise RuntimeError(f"Files differ on the stage host after the copy: {differing}")
    log.info("Stage copy verified by checksum: %s/%s", stage_dir, delivery_dir.name)


def build_manifest(
    *,
    started_at: str,
    finished_at: str,
    source_db: str,
    target_db: str,
    calculations_db: str,
    snapshot: dict[str, Any],
    calculations_snapshot: dict[str, Any],
    calculations_unpublished: list[str],
    transformation: dict[str, Any],
    archives: dict[str, dict[str, Any]],
    quality_metrics: dict[str, Any] | None,
    stage: str,
) -> dict[str, Any]:
    """``manifest.json`` of a delivery; release names stay here, not in the metrics API."""
    return {
        "started_at": started_at,
        "finished_at": finished_at,
        "source_database": source_db,
        "dehydrated_database": target_db,
        "calculations_database": calculations_db,
        "calculations_collections": calculations_snapshot,
        "calculations_unpublished_collections": calculations_unpublished,
        "collections": snapshot,
        "transformation": transformation,
        "archives": archives,
        "quality_metrics": quality_metrics
        and {"file": QUALITY_METRICS_FILE, "computed_on": target_db, **quality_metrics},
        "stage": stage,
    }
