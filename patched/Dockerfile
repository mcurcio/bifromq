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

# The official image with only the changed modules' jars replaced (`stage.sh` picks them).
FROM apache/bifromq:4.0.1-incubating@sha256:4f1e0f617d7666e4c218e8dfc9de4ca36fd6cd674c372017b5ec75e6b9fdfe95 AS official

# A jar that replaces nothing would leave both the old and the new classes on the class path.
FROM official AS checked
COPY out/lib/ /tmp/lib/
RUN cd /tmp/lib && for jar in *.jar; do \
      test -f "/home/bifromq/lib/$jar" || { echo "$jar is not in the official image" >&2; exit 1; }; \
    done

FROM official
COPY --chown=bifromq:bifromq --from=checked /tmp/lib/ /home/bifromq/lib/
COPY --chown=bifromq:bifromq out/PATCHES /home/bifromq/PATCHES
