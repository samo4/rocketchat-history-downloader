#!/bin/sh
# Incremental export of new messages, then download any new attachments.
set -e
cd "$(dirname "$0")"
PY=${PYTHON:-python}
[ -x .venv/Scripts/python ] && PY=.venv/Scripts/python
[ -x .venv/bin/python ] && PY=.venv/bin/python
"$PY" export-history.py settings.cfg
"$PY" download-attachments.py settings.cfg
