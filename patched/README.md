<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Patched image

This branch is Apache BifroMQ (Incubating) 4.0.1 with fixes that are not in a release. The image built
from it is **not** a release of the Apache Software Foundation.

The fixes make a new subscriber always get a topic's current retained value. In 4.0.1 it can miss the
value completely when the subscribe and the publish happen at about the same time, because the broker
delivers and stores a retained message in parallel and reads routes that may be out of date.

- `stage.sh` finds the modules whose main source differs from the `v4.0.1-incubating` tag and stages
  their jars.
- `Dockerfile` replaces those jars in the official image, pinned by digest. Everything else is unchanged.
- `/home/bifromq/PATCHES` in the image lists the modules and commits.

Build it:

```bash
./mvnw install -DskipTests
patched/stage.sh
docker build -t bifromq-patched patched
```

The image for `linux/amd64` is published to `ghcr.io/<owner>/bifromq-patched` on every push to
`release-v4.0.x`, tagged `4.0.1-incubating-<commit>`. The data format is that of 4.0.1, so a cluster can move
to it and back one node at a time.

Give the JVM `-XX:SoftMaxHeapSize` well below `-Xmx` when the heap is small and the collector is ZGC: above
90% heap the broker drops deliveries without an error (this is also so in 4.0.1).
