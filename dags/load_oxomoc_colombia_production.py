"""Copy the harvested ``oxomoc_colombia`` database to production (master.colav.co).

``dspace_capture`` triggers this DAG once every main-format harvest task has finished.
Production MongoDB only listens on its loopback interface, so the copy runs through
``ssh -N -L`` with a jump host, using a service account whose key may only forward ports.

The SSH connection (``ssh_conn_id``) holds:

- ``host`` / ``login``: production host and service account, e.g. ``master.colav.co`` /
  ``airflow-sync``; ``port`` is optional (22).
- ``extra.private_key``: the account's OpenSSH private key.
- ``extra.known_hosts``: known_hosts lines of the jump and production hosts; host keys are
  always verified.
- ``extra.jump_host`` (and optional ``extra.jump_user``, ``extra.jump_port``): the jump host.
- ``extra.remote_mongo_port``: MongoDB port on the production host (default 27017).
"""

from __future__ import annotations

import contextlib
import logging
import os
import socket
import subprocess
import tempfile
import time
from collections.abc import Iterable, Iterator
from datetime import timedelta
from typing import Any

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Param

from config.notifications import completion_callbacks

DAG_ID = "load_oxomoc_colombia_production"
SYNC_SUFFIX = "__sync_tmp"
# Working collections that must never reach production.
TRANSIENT_SUFFIXES = ("_previous", SYNC_SUFFIX)
HASH_CHUNK = 50


def collections_to_sync(names: Iterable[str]) -> list[str]:
    """Collections of the database that are copied, in a stable order."""
    return sorted(
        name
        for name in names
        if not name.startswith("system.") and not name.endswith(TRANSIENT_SUFFIXES)
    )


def shrinking_collections(
    local_counts: dict[str, int], remote_counts: dict[str, int], allowed: Iterable[str] = ()
) -> list[tuple[str, int, int]]:
    """``_records`` collections that would lose documents in production.

    A missing local collection counts as empty. ``allowed`` lists repositories (e.g.
    ``dspace_udem``) whose shrink was reviewed, such as after a change of domain.
    """
    allowed = set(allowed)
    shrinking = []
    for name, remote in sorted(remote_counts.items()):
        if not name.endswith("_records") or name.removesuffix("_records") in allowed:
            continue
        local = local_counts.get(name, 0)
        if local < remote:
            shrinking.append((name, local, remote))
    return shrinking


def collection_hashes(db: Any, names: list[str]) -> dict[str, str]:
    """MD5 of each existing collection's content (``dbHash``), in chunks to bound the lock."""
    hashes: dict[str, str] = {}
    for start in range(0, len(names), HASH_CHUNK):
        result = db.command({"dbHash": 1, "collections": names[start : start + HASH_CHUNK]})
        hashes.update(result.get("collections", {}))
    return hashes


def changed_collections(
    names: list[str], local_hashes: dict[str, str], remote_hashes: dict[str, str]
) -> list[str]:
    """Collections whose content differs from production or are missing there."""
    return [name for name in names if remote_hashes.get(name) != local_hashes.get(name)]


def copy_collection(source_db: Any, target_db: Any, name: str, batch_size: int = 1000) -> int:
    """Copy one collection into a temporary one and rename it over the target.

    The rename drops the old target in one step, so a reader never sees a partial
    collection, and an interrupted copy only leaves the temporary collection behind.
    """
    tmp_name = f"{name}{SYNC_SUFFIX}"
    target_db.drop_collection(tmp_name)
    tmp = target_db[tmp_name]
    source = source_db[name]
    copied = 0
    batch: list[dict[str, Any]] = []
    for doc in source.find({}, batch_size=batch_size):
        batch.append(doc)
        if len(batch) == batch_size:
            tmp.insert_many(batch, ordered=False)
            copied += len(batch)
            batch = []
    if batch:
        tmp.insert_many(batch, ordered=False)
        copied += len(batch)
    if copied == 0:
        target_db.create_collection(tmp_name)
    for index in source.list_indexes():
        if index["name"] == "_id_":
            continue
        options = {k: v for k, v in index.items() if k not in ("key", "v", "ns")}
        tmp.create_index(list(index["key"].items()), **options)
    stored = tmp.count_documents({})
    if stored != copied:
        raise RuntimeError(f"{name}: {stored} documents stored in {tmp_name}, {copied} read")
    tmp.rename(name, dropTarget=True)
    return copied


def build_ssh_config(
    *,
    host: str,
    user: str,
    port: int,
    jump_host: str,
    jump_user: str,
    jump_port: int,
    key_path: str,
    known_hosts_path: str,
) -> str:
    """OpenSSH client config: the production host reached through the jump host.

    ProxyJump does not pass command-line options to the jump host, so both hosts get
    their own block with the key, strict host-key checking and no agent or password.
    """
    common = (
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
    return (
        f"Host jump\n  HostName {jump_host}\n  User {jump_user}\n  Port {jump_port}\n{common}"
        f"Host production\n  HostName {host}\n  User {user}\n  Port {port}\n"
        f"  ProxyJump jump\n  ExitOnForwardFailure yes\n{common}"
    )


def free_local_port() -> int:
    """A currently free TCP port on the loopback interface."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_port(port: int, process: subprocess.Popen, timeout: float = 60.0) -> None:
    """Wait until the tunnel accepts connections, failing if ssh exits first."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stderr = process.stderr.read().decode(errors="replace") if process.stderr else ""
            raise RuntimeError(f"ssh tunnel exited with {process.returncode}: {stderr.strip()}")
        with contextlib.suppress(OSError), socket.create_connection(("127.0.0.1", port), 1):
            return
        time.sleep(1)
    raise RuntimeError(f"ssh tunnel did not open port {port} within {timeout:.0f} s")


@contextlib.contextmanager
def production_tunnel(conn: Any) -> Iterator[int]:
    """Forward a local port to production MongoDB; yields the local port.

    The key and known_hosts only exist in a private temporary directory while the tunnel
    is open, and are never logged.
    """
    extra = conn.extra_dejson
    for field in ("private_key", "known_hosts", "jump_host"):
        if not extra.get(field):
            raise ValueError(f"SSH connection {conn.conn_id!r} lacks extra.{field}")
    with tempfile.TemporaryDirectory(prefix="oxomoc_sync_") as workdir:
        key_path = os.path.join(workdir, "id_key")
        known_hosts_path = os.path.join(workdir, "known_hosts")
        config_path = os.path.join(workdir, "ssh_config")
        files = (
            (key_path, extra["private_key"].strip() + "\n"),
            (known_hosts_path, extra["known_hosts"].strip() + "\n"),
            (
                config_path,
                build_ssh_config(
                    host=conn.host,
                    user=conn.login,
                    port=int(conn.port or 22),
                    jump_host=extra["jump_host"],
                    jump_user=extra.get("jump_user") or conn.login,
                    jump_port=int(extra.get("jump_port") or 22),
                    key_path=key_path,
                    known_hosts_path=known_hosts_path,
                ),
            ),
        )
        for path, content in files:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w") as handle:
                handle.write(content)
        port = free_local_port()
        remote_port = int(extra.get("remote_mongo_port") or 27017)
        process = subprocess.Popen(
            [
                "ssh",
                "-F",
                config_path,
                "-N",
                "-L",
                f"127.0.0.1:{port}:127.0.0.1:{remote_port}",
                "production",
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        try:
            wait_for_port(port, process)
            yield port
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()


def sync_to_production(
    mongo_conn_id: str,
    mongo_db: str,
    ssh_conn_id: str,
    target_db: str,
    allow_shrink: list[str] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Task function: copy the collections that changed to production, behind a shrink gate."""
    from airflow.exceptions import AirflowFailException
    from airflow.providers.mongo.hooks.mongo import MongoHook
    from airflow.sdk import BaseHook
    from pymongo import MongoClient

    log = logging.getLogger(__name__)
    local_client: Any = MongoHook(mongo_conn_id).get_conn()
    local = local_client[mongo_db]
    names = collections_to_sync(local.list_collection_names())
    if not names:
        raise AirflowFailException(f"{mongo_db} has no collections to copy")

    conn = BaseHook.get_connection(ssh_conn_id)
    with production_tunnel(conn) as port:
        remote_client: Any = MongoClient(
            f"mongodb://127.0.0.1:{port}/?directConnection=true",
            serverSelectionTimeoutMS=30000,
        )
        try:
            remote_client.admin.command("ping")
            remote = remote_client[target_db]
            remote_names = collections_to_sync(remote.list_collection_names())
            local_counts = {name: local[name].estimated_document_count() for name in names}
            remote_counts = {name: remote[name].estimated_document_count() for name in remote_names}

            shrinking = shrinking_collections(local_counts, remote_counts, allow_shrink or ())
            if shrinking:
                raise AirflowFailException(
                    "Copy cancelled: these collections would lose documents in production "
                    f"(collection, local, production): {shrinking}. Review them and rerun with "
                    "allow_shrink listing the repositories, e.g. ['dspace_udem']."
                )

            local_hashes = collection_hashes(local, names)
            remote_hashes = collection_hashes(remote, [n for n in names if n in remote_counts])
            plan = changed_collections(names, local_hashes, remote_hashes)
            production_only = sorted(set(remote_names) - set(names))
            summary: dict[str, Any] = {
                "collections": len(names),
                "changed": len(plan),
                "documents": sum(local_counts[name] for name in plan),
                "production_only": production_only,
                "dry_run": dry_run,
            }
            log.info("Sync plan %s -> production %s: %s", mongo_db, target_db, summary)
            log.info("Changed collections: %s", plan)
            if dry_run:
                return summary

            for position, name in enumerate(plan, start=1):
                started = time.monotonic()
                copied = copy_collection(local, remote, name)
                log.info(
                    "[%d/%d] %s: %d documents in %.0f s",
                    position,
                    len(plan),
                    name,
                    copied,
                    time.monotonic() - started,
                )
            stored = {name: remote[name].estimated_document_count() for name in plan}
            mismatched = [
                (name, local_counts[name], stored[name])
                for name in plan
                if stored[name] != local_counts[name]
            ]
            if mismatched:
                raise RuntimeError(f"Counts differ after the copy: {mismatched}")
            log.info("Production %s updated: %s", target_db, summary)
            return summary
        finally:
            remote_client.close()


def sync_task(params: dict[str, Any]) -> dict[str, Any]:
    """PythonOperator entry point; reads the typed run params (templating would stringify)."""
    return sync_to_production(
        mongo_conn_id=params["mongo_conn_id"],
        mongo_db=params["mongo_db"],
        ssh_conn_id=params["ssh_conn_id"],
        target_db=params["target_db"],
        allow_shrink=list(params.get("allow_shrink") or []),
        dry_run=bool(params.get("dry_run", False)),
    )


default_args = {
    "owner": "impactu",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(hours=1),
}


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description="Copy oxomoc_colombia to production MongoDB after the DSpace harvest",
    schedule=None,
    max_active_runs=1,
    catchup=False,
    is_paused_upon_creation=True,
    params={
        "mongo_conn_id": Param("mongodb_default", type="string"),
        "mongo_db": Param("oxomoc_colombia", type="string"),
        "ssh_conn_id": Param("ssh_oxomoc_production", type="string"),
        "target_db": Param("oxomoc_colombia", type="string"),
        "allow_shrink": Param(
            [],
            type="array",
            description="Repositories allowed to lose records in production, e.g. dspace_udem",
        ),
        "dry_run": Param(False, type="boolean", description="Only log what would be copied"),
    },
    **completion_callbacks(),
) as dag:
    PythonOperator(task_id="sync_to_production", python_callable=sync_task)
