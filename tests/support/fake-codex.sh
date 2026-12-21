#!/bin/sh
set -eu

[ "$#" -eq 5 ]
[ "$1" = queue ]
[ "$2" = --thread ]
[ "$4" = --message ]
export FAKE_THREAD="$3"
export FAKE_MESSAGE="$5"
exec "$FAKE_TEST_EXE" --exact fake_backend --nocapture
