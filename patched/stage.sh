#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Stages what the patched image adds to the official one, in OUT (default: patched/out):
#   lib/     the jar of every module whose main source differs from the BASE release
#   PATCHES  which modules differ, and the commits that changed them
# Run it after `./mvnw install -DskipTests`. It needs the BASE tag in the clone.
set -euo pipefail
cd "$(dirname "$0")/.."

BASE=${BASE:-v4.0.1-incubating}
OUT=${1:-patched/out}
version=${BASE#v}

mapfile -t modules < <(git diff --name-only "$BASE" HEAD -- '*/src/main/*' | sed 's#/src/main/.*##' | sort -u)
if [ ${#modules[@]} -eq 0 ]; then
  echo "no module differs from $BASE" >&2
  exit 1
fi

rm -rf "$OUT"
mkdir -p "$OUT/lib"
for module in "${modules[@]}"; do
  cp "$module/target/$(basename "$module")-$version.jar" "$OUT/lib/"
done

{
  echo "Based on Apache BifroMQ (Incubating) $version. Modified; not a release of the Apache Software Foundation."
  echo
  echo "Source: ${SOURCE_URL:-$(git remote get-url origin)} at $(git rev-parse HEAD)"
  echo
  echo "Modules replaced:"
  printf '  %s\n' "${modules[@]}"
  echo
  echo "Changes since $BASE:"
  git log --no-merges --format='  %h %s' "$BASE..HEAD"
} > "$OUT/PATCHES"

IFS=,
echo "${modules[*]}"
