from __future__ import annotations

import os
import shlex
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_PROJECT_DIR = "/database/ssv-veo"
PYTHON_BIN = "venv/bin/python"
PROFILE_DIR = ".local/veo-fetch/browser-profile"
ENV_FILE = ".env"
MANIFEST_PATH = "data/veo_manifest.json"
OUTPUT_ROOT = "data/raw/veo"


def _manifest_summary_command() -> str:
    code = (
        "import json, pathlib; "
        f"p = pathlib.Path({MANIFEST_PATH!r}); "
        "data = json.loads(p.read_text(encoding='utf-8')); "
        "records = data.get('records', []); "
        "statuses = {}; "
        "[statuses.__setitem__(r.get('status', 'missing'), statuses.get(r.get('status', 'missing'), 0) + 1) for r in records]; "
        "print(f'[veo-dag] manifest={p} records={len(records)} statuses={statuses}', flush=True)"
    )
    return shlex.join([PYTHON_BIN, "-c", code])


def veo_fetch_command(*args: str) -> str:
    project_dir = os.environ.get("SSV_VEO_PROJECT_DIR", DEFAULT_PROJECT_DIR)
    command = [
        PYTHON_BIN,
        "-m",
        "veo_fetch",
        "--profile-dir",
        PROFILE_DIR,
        *args,
    ]
    return "\n".join(
        [
            "set -euo pipefail",
            f"PROJECT_DIR=${{SSV_VEO_PROJECT_DIR:-{shlex.quote(project_dir)}}}",
            "cd \"${PROJECT_DIR}\"",
            "echo \"[veo-dag] start=$(date -Is)\"",
            "echo \"[veo-dag] user=$(id)\"",
            "echo \"[veo-dag] pwd=$(pwd)\"",
            f"echo \"[veo-dag] python={PYTHON_BIN}\"",
            "if [ -n \"${SSV_VEO_PLAYWRIGHT_BROWSERS_PATH:-}\" ]; then",
            "  export PLAYWRIGHT_BROWSERS_PATH=\"${SSV_VEO_PLAYWRIGHT_BROWSERS_PATH}\"",
            "elif [ -z \"${PLAYWRIGHT_BROWSERS_PATH:-}\" ]; then",
            "  export PLAYWRIGHT_BROWSERS_PATH=\"${HOME}/.cache/ms-playwright\"",
            "fi",
            "export PYTHONUNBUFFERED=1",
            "export DEBUG=${DEBUG:-pw:api,pw:browser*}",
            "echo \"[veo-dag] PLAYWRIGHT_BROWSERS_PATH=${PLAYWRIGHT_BROWSERS_PATH}\"",
            (
                "CHROMIUM_BIN=\"$(find \"${PLAYWRIGHT_BROWSERS_PATH}\" -maxdepth 4 -type f "
                "\\( -name 'chrome-headless-shell' -o -name 'headless_shell' -o -name 'chrome' \\) "
                "-perm /111 2>/dev/null | head -n 1 || true)\""
            ),
            "if [ -n \"${CHROMIUM_BIN}\" ]; then",
            "  echo \"[veo-dag] chromium_bin=${CHROMIUM_BIN}\"",
            "else",
            "  echo \"[veo-dag] missing Playwright Chromium binary under ${PLAYWRIGHT_BROWSERS_PATH}\"",
            "  ls -ld \"${PLAYWRIGHT_BROWSERS_PATH}\" || true",
            "  exit 1",
            "fi",
            f"test -x {shlex.quote(PYTHON_BIN)}",
            f"test -f {shlex.quote(MANIFEST_PATH)}",
            _manifest_summary_command(),
            f"echo \"[veo-dag] command={shlex.join(command)}\"",
            shlex.join(command),
            "echo \"[veo-dag] finish=$(date -Is)\"",
        ]
    )


with DAG(
    dag_id="ssv_veo_manifest_pipeline",
    description="Run the SSV Veo manifest download and event discovery pipeline.",
    default_args={
        "owner": "ssv-veo",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    schedule_interval="25 18 * * *",  # Daily 18:25 UTC (01:25 Asia/Ho_Chi_Minh)
    start_date=datetime(2026, 5, 14, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["veo", "ssv", "browser-automation"],
) as dag:
    auto_login = BashOperator(
        task_id="auto_login",
        bash_command=veo_fetch_command(
            "login",
            "--auto",
            "--headless",
            "--env-file",
            ENV_FILE,
        ),
    )

    download_missing = BashOperator(
        task_id="download_missing",
        bash_command=veo_fetch_command(
            "download",
            "--manifest",
            MANIFEST_PATH,
            "--output-root",
            OUTPUT_ROOT,
            "--headless",
            "--retries",
            "2",
        ),
    )

    discover_events = BashOperator(
        task_id="discover_events",
        bash_command=veo_fetch_command(
            "discover-events",
            "--manifest",
            MANIFEST_PATH,
            "--output-root",
            OUTPUT_ROOT,
            "--headless",
        ),
    )

    auto_login >> download_missing >> discover_events
  