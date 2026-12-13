"""Airflow execution bridge for plugins.news_intelligence stages.

Runs stages directly in-process inside Airflow's Python environment via PostgresHook
(native Python tracebacks & logging, no subprocess overhead). Only falls back to the
isolated worker venv (/opt/airflow/gdelt-jev-venv) for HTML full-text extraction
(`fetch`) if `trafilatura` or `lxml` is not installed in the Airflow venv.
"""

from __future__ import annotations

import importlib.util
import json
import logging
from pathlib import Path
import subprocess
import threading
from typing import Any, Dict, List

from airflow.providers.postgres.hooks.postgres import PostgresHook

LOG = logging.getLogger(__name__)
CONNECTION_EXTRAS = ("sslmode", "sslrootcert", "sslcert", "sslkey")


def _can_run_in_process(stage: str) -> bool:
    if stage == "fetch":
        return (
            importlib.util.find_spec("trafilatura") is not None
            and importlib.util.find_spec("lxml") is not None
        )
    return True


def _run_in_process(stage: str, *, postgres_conn_id: str, args: Dict[str, Any]) -> Dict[str, Any]:
    from plugins.news_intelligence import pipeline

    handlers = {
        "sync_entities": lambda db, payload: pipeline.stage_sync_entities(db, payload["config"]),
        "prepare_ingest": pipeline.stage_prepare_ingest,
        "discover": pipeline.stage_discover,
        "fetch": pipeline.stage_fetch_articles,
        "finalize_ingest": pipeline.stage_finalize_ingest,
        "score_chat": pipeline.stage_score_chat,
        "score_decisions": pipeline.stage_score_decisions,
    }
    if stage not in handlers:
        raise ValueError(f"Unknown news_intelligence stage: {stage!r}")

    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    conn = hook.get_conn()
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
        return handlers[stage](conn, args)
    finally:
        conn.close()


def _run_subprocess(
    stage: str,
    *,
    postgres_conn_id: str,
    worker_python: str,
    repo_root: Path,
    args: Dict[str, Any],
) -> Dict[str, Any]:
    conn = PostgresHook(postgres_conn_id=postgres_conn_id).get_connection(postgres_conn_id)
    extras = conn.extra_dejson
    conn_params: Dict[str, Any] = {
        "host": conn.host,
        "port": conn.port or 5432,
        "dbname": conn.schema,
        "user": conn.login,
        "password": conn.password,
        "connect_timeout": 10,
        **{name: extras[name] for name in CONNECTION_EXTRAS if name in extras},
    }
    payload = json.dumps({"stage": stage, "connection": conn_params, **args}, default=str)
    proc = subprocess.Popen(
        [worker_python, "-m", "plugins.news_intelligence.worker"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        cwd=str(repo_root),
        bufsize=1,
    )
    assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None
    try:
        proc.stdin.write(payload)
        proc.stdin.close()
    except BrokenPipeError:
        pass

    stdout_chunks: List[str] = []

    def _drain_stdout() -> None:
        stdout_chunks.append(proc.stdout.read())

    reader = threading.Thread(target=_drain_stdout, daemon=True)
    reader.start()

    stderr_lines: List[str] = []
    for raw_line in proc.stderr:
        line = raw_line.rstrip()
        if line:
            stderr_lines.append(line)
            LOG.info("[news_worker:%s] %s", stage, line)

    proc.wait()
    reader.join()
    stdout_text = "".join(stdout_chunks)

    if proc.returncode != 0:
        tail = "\n".join(stderr_lines[-30:]) if stderr_lines else "(no stderr)"
        raise RuntimeError(
            f"news_intelligence worker stage={stage!r} exited with code {proc.returncode}:\n{tail}"
        )
    lines = [line.strip() for line in stdout_text.splitlines() if line.strip()]
    if not lines:
        return {}
    return json.loads(lines[-1])


def run_news_worker(
    stage: str,
    *,
    postgres_conn_id: str,
    worker_python: str,
    repo_root: Path,
    **arguments: Any,
) -> Dict[str, Any]:
    """Execute one news_intelligence stage directly in Python (or isolated venv for HTML fetch)."""
    if _can_run_in_process(stage):
        return _run_in_process(stage, postgres_conn_id=postgres_conn_id, args=arguments)
    LOG.info(
        "Stage %r requires trafilatura/lxml not present in Airflow venv; delegating to %s",
        stage,
        worker_python,
    )
    return _run_subprocess(
        stage,
        postgres_conn_id=postgres_conn_id,
        worker_python=worker_python,
        repo_root=repo_root,
        args=arguments,
    )
