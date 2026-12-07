#!/bin/sh
set -eu
FANOUT_DRIVER_DIR=$PWD
FANOUT_TEST_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
export FANOUT_DRIVER_DIR FANOUT_TEST_ROOT
exec go -C "$FANOUT_TEST_ROOT" run ./internal/tests --packagesdriver "$@"
