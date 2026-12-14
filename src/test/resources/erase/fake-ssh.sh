#!/usr/bin/env bash
#
# Simulates ssh for the tests: ignores the options and the user and host, and runs the command locally.
#
while [[ "$1" == -* ]]; do
  shift 2
done
shift
exec bash -c "$*"
