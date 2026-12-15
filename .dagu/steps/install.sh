#!/usr/bin/env bash
# Installs requirements.txt (without Playwright) and tzdata into the stock
# python:3.11 image.
#
# The runner's connection to PyPI fails at times (on 2026-12-15 it refused
# supabase, and three sectors_us_pipeline runs could not install uv), so
# packages are downloaded into /cache/wheels and installed from there. When
# PyPI does not answer, the wheels an earlier run kept install offline, and
# when those are not enough the install is tried again a minute later.
# Usage: install.sh
set -euo pipefail

export PIP_DISABLE_PIP_VERSION_CHECK=1
export PIP_ROOT_USER_ACTION=ignore

# Without the /cache mount the wheels last only this run, but the retries
# still apply
if grep -q " /cache " /proc/mounts; then
    WHEELS=/cache/wheels

else
    WHEELS=/tmp/wheels
fi

ATTEMPTS=5
WAIT_SECONDS=60

# Playwright is only for auth_bootstrap.py, the one-time login. tzdata makes
# sure ZoneInfo("Asia/Jakarta") resolves whatever the image ships
grep -vi '^playwright' requirements.txt > /tmp/requirements.txt
echo tzdata >> /tmp/requirements.txt
mkdir -p "$WHEELS"

for attempt in $(seq "$ATTEMPTS"); do
    # Refreshes the kept wheels when PyPI answers
    if ! pip download --quiet --dest "$WHEELS" -r /tmp/requirements.txt; then
        echo "attempt $attempt: PyPI did not answer, trying the wheels in $WHEELS" >&2
    fi

    if pip install --quiet --no-index --find-links "$WHEELS" -r /tmp/requirements.txt; then
        echo "install ok: $(python --version), wheels from $WHEELS"

        exit 0
    fi

    if [ "$attempt" -lt "$ATTEMPTS" ]; then
        echo "attempt $attempt: no install yet, trying again in ${WAIT_SECONDS}s" >&2
        sleep "$WAIT_SECONDS"
    fi
done

echo "install failed after $ATTEMPTS attempts: PyPI did not answer and $WHEELS lacks a package" >&2

exit 1
