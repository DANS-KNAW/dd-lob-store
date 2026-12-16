#!/usr/bin/env bash
#
# Simulates dmftar for the tests, with GNU tar. A dmftar <name>.dmftar holds one volume 0000/<name>.dmftar.tar, its listing (.idx, in the format of
# tar -tv) and its MD5 checksum (.chksum). As on the SURF Data Archive, the volume directory is read-only, the dmftar directory itself is not.
# Supports -cf, -t -f, -x -f with --files-from0, and --verify -f.
#
mode=""
archive=""
files_from=""
while [ $# -gt 0 ]; do
  case "$1" in
    -cf) mode=create; archive="$2"; shift 2 ;;
    -t) mode=list; shift ;;
    -x) mode=extract; shift ;;
    --verify) mode=verify; shift ;;
    -f) archive="$2"; shift 2 ;;
    --files-from0=*) files_from="${1#--files-from0=}"; shift ;;
    *) shift ;;
  esac
done
name=$(basename "$archive")
volume="$archive/0000/$name.tar"
case "$mode" in
  create)
    mkdir -p "$archive/0000" &&
      tar -cf "$volume" . &&
      tar -tvf "$volume" > "$volume.idx" &&
      (cd "$archive/0000" && md5sum "$name.tar" > "$name.tar.chksum") &&
      chmod -R a-w "$archive/0000"
    ;;
  list)
    echo "[$(date '+%F %T')] Called by: fake-dmftar"
    echo "volume #1"
    cat "$volume.idx"
    ;;
  extract)
    tar -xf "$volume" --null -T "$files_from"
    ;;
  verify)
    (cd "$archive/0000" && md5sum --quiet -c "$name.tar.chksum") || { echo "checksum failure in $volume" >&2; exit 1; }
    ;;
  *)
    echo "fake-dmftar: unsupported arguments" >&2
    exit 2
    ;;
esac
