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
# Swaps the old and the new version of a bucket in the LOB store on the DMF host: moves the old version to <bucket>.old/ and the new version
# from <bucket>.partial/ into its place. Can be resumed after each of the two moves: the state of the directories shows what is left to do.
# Runs on the DMF host, sent over ssh on stdin (sh -s), so it must be plain POSIX sh.
#
# Usage: swap.sh <path of the LOB store> <bucket>
#
cd "$1" || exit 1
b=$2
if [ -d "$b.partial/$b.dmftar" ]; then
  if [ -e "$b.dmftar" ]; then
    if [ -e "$b.old/$b.dmftar" ]; then
      echo "$b.old/$b.dmftar already exists" >&2
      exit 1
    fi
    mkdir -p "$b.old" && mv "$b.dmftar" "$b.old/" || exit 1
  fi
  mv "$b.partial/$b.dmftar" "$b.dmftar" || exit 1
fi
test -d "$b.dmftar"
