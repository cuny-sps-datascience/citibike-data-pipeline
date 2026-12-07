"""Databricks task entry point. Serverless tasks cannot set environment variables, so this sets them from
the parameters and then runs a script given relative to the repo root.

  run_task.py --repo /Workspace/.../files --env DATA_ROOT=/Volumes/main/citibike_team5/team5 --env NUM_THREADS=4 \
              --secret-env AWS_ACCESS_KEY_ID=team5/aws_access_key_id \
              -- src/02_train.py full --product dayahead

--repo is the folder that holds src/ and data_pipeline/. Serverless runs this file without __file__, so the
jobs pass it. Locally it defaults to the parent of src/.
--secret-env NAME=scope/key reads a Databricks secret and does not print it.
"""
from __future__ import annotations

import os
import runpy
import sys
from pathlib import Path

try:
    REPO = Path(__file__).resolve().parent.parent
except NameError:  # serverless
    REPO = None


def main(argv=None):
    repo = REPO
    argv = list(sys.argv[1:] if argv is None else argv)
    if "--" not in argv:
        raise SystemExit("usage: run_task.py [--repo DIR] [--env K=V ...] [--secret-env K=scope/key ...] -- script.py [args]")
    cut = argv.index("--")
    opts, rest = argv[:cut], argv[cut + 1:]
    i = 0
    while i < len(opts):
        flag, val = opts[i], opts[i + 1]
        name, _, value = val.partition("=")
        if flag == "--repo":
            repo = Path(val)
        elif flag == "--env":
            os.environ[name] = value
        elif flag == "--secret-env":
            from databricks.sdk.runtime import dbutils  # only exists on Databricks
            scope, _, key = value.partition("/")
            os.environ[name] = dbutils.secrets.get(scope=scope, key=key)
        else:
            raise SystemExit(f"unknown option {flag}")
        i += 2
    if repo is None:
        raise SystemExit("pass --repo <folder that holds src/ and data_pipeline/>")
    script = (repo / rest[0]).resolve()
    sys.argv = [str(script)] + rest[1:]
    sys.path.insert(0, str(script.parent))
    print(f"run_task: {rest[0]} {' '.join(rest[1:])}", flush=True)
    try:
        runpy.run_path(str(script), run_name="__main__")
    except SystemExit as e:
        # Databricks counts any SystemExit as a failed task, even exit code 0
        if e.code not in (None, 0):
            raise


if __name__ == "__main__":
    main()
