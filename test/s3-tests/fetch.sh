#!/bin/bash
# Copyright (C) 2026 The Labaz Authors
# SPDX-License-Identifier: Apache-2.0
#
# Fetches s3-tests, as of the ceph commit ./pins names, into <tests dir>, for
# run.py --tests. It is one directory of ceph's tree, so only that is fetched.
#
#   fetch.sh <tests dir>

set -euo pipefail

if [ $# -ne 1 ]; then
    echo "Usage: $0 <tests dir>" >&2
    exit 1
fi
here=$(cd "$(dirname "$0")" && pwd)
. "$here/pins"
path=src/test/rgw/s3-tests

mkdir -p "$1"
clone=$(mktemp -d)
trap 'rm -rf "$clone"' EXIT
git -C "$clone" init --quiet
git -C "$clone" remote add origin https://github.com/ceph/ceph.git
git -C "$clone" sparse-checkout set "$path"
git -C "$clone" fetch --quiet --depth 1 --filter=blob:none origin "$CEPH_COMMIT"
git -C "$clone" checkout --quiet FETCH_HEAD
cp -r "$clone/$path/." "$1"
