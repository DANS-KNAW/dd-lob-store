#!/bin/sh
#
# Copyright (C) 2026 DANS - Data Archiving and Networked Services (info@dans.knaw.nl)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Deletes files or directories in the directory of the LOB store on the DMF host, if they exist, making them writable first (dmftar makes its
# archives read-only). Only names directly in that directory are accepted.
# Runs on the DMF host, sent over ssh on stdin (sh -s), so it must be plain POSIX sh.
#
# Usage: delete.sh <path of the LOB store> <name>...
#
cd "$1" || exit 1
shift
for d in "$@"; do
  case "$d" in
    '' | . | .. | */*)
      echo "Refusing to delete '$d': not a name in the LOB store directory" >&2
      exit 1
      ;;
  esac
  if [ -e "$d" ]; then
    chmod -R u+w "$d" && rm -rf "$d" || exit 1
  fi
done
