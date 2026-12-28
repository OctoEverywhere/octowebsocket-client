#!/bin/sh
# Build by default. Use 'sh upload.sh testpypi' or 'sh upload.sh pypi' to upload.
set -eu
exec python3 "$(dirname "$0")/release.py" "$@"
