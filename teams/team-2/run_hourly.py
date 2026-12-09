"""Hourly runner for the G Train Monitor.

Runs the edge case tests (4_edge_case_tests.ipynb), the live scorer (2_score_live.ipynb) and the page builder
(3_monitor_page.ipynb), and, when an
S3 bucket is configured, uploads the page. Windows Task Scheduler starts it once an hour.

Each notebook is executed by Jupyter in a fresh kernel, exactly as if it were run top to bottom by hand,
with the production settings already in the notebooks (SCORE_HOUR = None, logs written).

Upload settings come from environment variables, never from this file:
    GTM_S3_BUCKET   bucket name; leave unset to skip the upload
    GTM_S3_KEY      object key for the page (default: contributions/team-2/monitor/index.html)
    GTM_S3_REGION   bucket region (default: us-west-2)
AWS credentials are read by boto3 from the usual places (environment variables or ~/.aws/credentials).

Usage:  <python with the project packages> run_hourly.py
        (the notebooks run in the Jupyter kernel named by GTM_KERNEL, default "gtm")
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

# ── Paths ────────────────────────────────────────────────────────────────────
PRODUCTION = Path(__file__).resolve().parent
LOG_DIR = PRODUCTION / "logs"
RUN_DIR = LOG_DIR / "runs"                 # executed copies of the notebooks from the latest run
RUNNER_LOG = LOG_DIR / "runner.log"        # one line per step, kept for the runbook
PAGE_FILE = PRODUCTION / "site" / "index.html"

# The edge case tests run first: if the feed logic is broken, nothing is scored or published
STEPS = ["4_edge_case_tests.ipynb", "2_score_live.ipynb", "3_monitor_page.ipynb"]

# Jupyter kernel the notebooks run in. It is registered once from the Python that has the project's
# packages (lightgbm, folium, joblib), so the runner never depends on which Python is the default:
#     <that python> -m ipykernel install --user --name gtm --display-name "Python (G Train Monitor)"
KERNEL = os.environ.get("GTM_KERNEL", "gtm")
NOTEBOOK_TIMEOUT = 600                     # seconds per cell before Jupyter gives up


def log(message: str) -> None:
    """Append a time stamped line to the runner log and echo it."""
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S}  {message}"
    print(line, flush=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with RUNNER_LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def run_notebook(name: str) -> bool:
    """Execute one notebook with Jupyter; the executed copy goes to logs/runs. True if it finished cleanly."""
    RUN_DIR.mkdir(parents=True, exist_ok=True)
    out_name = name.replace(".ipynb", "_last.ipynb")
    cmd = [sys.executable, "-m", "jupyter", "nbconvert", "--to", "notebook", "--execute",
           f"--ExecutePreprocessor.timeout={NOTEBOOK_TIMEOUT}",
           f"--ExecutePreprocessor.kernel_name={KERNEL}",
           "--output-dir", str(RUN_DIR), "--output", out_name, str(PRODUCTION / name)]
    start = time.time()
    # cwd = Production, so the notebooks can import production_common
    result = subprocess.run(cmd, cwd=PRODUCTION, capture_output=True, text=True)
    seconds = time.time() - start
    if result.returncode == 0:
        log(f"OK      {name} ({seconds:.0f} s)")
        return True
    # Keep the last lines of Jupyter's error, which name the failing cell and exception
    tail = " | ".join(line.strip() for line in result.stderr.strip().splitlines()[-6:])
    log(f"FAILED  {name} ({seconds:.0f} s): {tail}")
    return False


def upload_page() -> None:
    """Upload the page to S3 when GTM_S3_BUCKET is set; otherwise do nothing."""
    bucket = os.environ.get("GTM_S3_BUCKET")
    if not bucket:
        log("SKIP    upload (GTM_S3_BUCKET not set)")
        return
    key = os.environ.get("GTM_S3_KEY", "contributions/team-2/monitor/index.html")
    region = os.environ.get("GTM_S3_REGION", "us-west-2")
    try:
        import boto3
        s3 = boto3.client("s3", region_name=region)
        s3.put_object(
            Bucket=bucket, Key=key, Body=PAGE_FILE.read_bytes(),
            ContentType="text/html; charset=utf-8",   # the browser shows the page instead of downloading it
            CacheControl="max-age=60",                # browsers check for a new version after a minute
        )
        log(f"OK      upload to s3://{bucket}/{key}")
    except Exception as error:                        # keep the runner alive; the next hour tries again
        log(f"FAILED  upload: {type(error).__name__}: {error}")


def main() -> int:
    log("START   hourly run")
    for name in STEPS:
        if not run_notebook(name):
            # A failed test or scorer means no new hour; the page would only repeat the old one, so stop here
            log("STOP    run ended early")
            return 1
    upload_page()
    log("DONE    hourly run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
