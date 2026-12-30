# HomeObject
[![Conan Build](https://github.com/eBay/homeobject/actions/workflows/conan_build.yml/badge.svg?branch=main)](https://github.com/eBay/homeobject/actions/workflows/conan_build.yml)
[![CodeCov](https://codecov.io/gh/eBay/HomeObject/branch/main/graph/badge.svg)](https://codecov.io/gh/eBay/HomeObject)

Replicated BLOB Store built upon [HomeStore](https://github.com/eBay/HomeStore).

## Terminology
HomeObject implements the management and persistence of three primary client visible “objects” that can be acted upon.

### BLOB (Binary Large Object)
A BLOB (or Blob) is an opaque set of bits of variable length. The contents of which are only consumed by the original
client application. This is the basic unit of storage made available Application. An identifier is returned as the
result of a Blob Put that the Application must use during retrieval in the future via a Blob Get operation.

A Blob *typically* represents a portion of a greater Named Object that is managed by the Application (e.g. an S3
gateway). Blobs are immutable (only deletion is allowed) and can not be moved between Shards.

[BlobManager API](https://github.com/eBay/HomeObject/blob/main/src/include/homeobject/blob_manager.hpp)

### Shard
A Shard represents a collection of Blobs; It is created up-front by the client and reserves a physical region of
storage. An identifier is returned as the result of Shard creation that is later used when writing addressing a Blob.

A Shard can be in two states, Open or Sealed. A Sealed Shard still maintains the Blobs written to it, but has returned
the physical region and its available capacity to the allocator and is forever Read Only. Shards enable better
allocation management and local grouping of related bucket writes as well as efficient garbage cleanup. It is possible
to move/copy a sealed Shard to another Pg for the purposes of capacity management or tiering.

[ShardManager API](https://github.com/eBay/HomeObject/blob/main/src/include/homeobject/shard_manager.hpp)

### Pg (Placement Group)
A Pg is an abstraction around the replication of a set of Shards. Pgs are maintained (replicated) along with all Shards
(and Blobs) they contain by a set of HomeObject instances. How these collections are formed is outside the concern of
HomeObject, but is used when addressing a particular Replicated Device (see Homestore Services).

Pgs can be remapped across instances of HomeObject for the purposes of load balancing or remediating a failure. The
management and scheduling of Pgs is the concern of the Application.

[PgManager API](https://github.com/eBay/HomeObject/blob/main/src/include/homeobject/pg_manager.hpp)

## Application Diagram

![HomeObject Overview](docs/imgs/homeobject.png)

## Build

### System Pre-requisites
* CMake 3.13 or later
* conan 1.x (`pipx install conan~=1`)
* libaio-dev (assuming Ubuntu)
* uuid-dev (assuming Ubuntu)

### Dependencies
* SISL
```
$ git clone https://github.com/eBay/sisl
$ cd sisl & ./prepare.sh && conan export . oss/master
```

* IOManager
```
$ git clone https://github.com/eBay/iomanager
$ cd iomanager & ./prepare.sh && conan export . oss/master
```

* HomeStore
```
$ git clone https://github.com/eBay/homestore
$ cd homestore && conan export . oss/master
```

### Compilation
```
$ mkdir build
$ cd build

# Install all dependencies
$ conan install --build missing <path_to_homeobject>

# Build and Test
$ conan build <path_to_homeobject>
```

## PG replication status

`PGStats::members`, `GET /api/v1/pg?pg_id=<id>` and `GET /api/v1/pg_quorum?pg_id=<id>` report
two per-peer log indexes. `last_append_lsn` reports the last appended log index, previously exposed
as `last_commit_lsn`. `last_commit_lsn` now reports the last log index applied to the peer's state
machine. A remote `last_commit_lsn` of `0` means unknown, for example during a rolling upgrade.
If a peer has no status entry, `/api/v1/pg` omits both LSN fields, while `/api/v1/pg_quorum` reports
`0`. Follower apply reporting does not change write acknowledgements.

HomeObject 4.5.0 changes the C++ `peer_info` layout. Rebuild C++ consumers against the new package.

## HTTP blob diagnostics

The HomeStore backend exposes `GET /api/v1/blob?shard_id=<id>&blob_id=<id>` on the application's
HTTP server. IDs accept decimal or `0x`-prefixed hexadecimal values. The response is the full blob
payload as `application/octet-stream`, read from the local replica; the request is not forwarded
to the leader.

Validation failures reject the read by default. To download corrupted bytes for diagnosis:

```sh
curl --fail 'http://localhost:5000/api/v1/blob?shard_id=0x1000000000001&blob_id=0&debug_skip_verify=true' \
  --output blob.bin
```

`debug_skip_verify` accepts only `true` or `false`. With `true`, header validity, header checksum,
blob identity, and payload checksum checks still run, but validation failures are logged as errors
instead of rejecting the read. This is separate from the client API's `allow_skip_verify`,
which permits skipping checksum verification for optimized partial reads.

If an empty payload, corrupted payload bounds, or a truncated header prevent safe access to the payload, the debug
read returns the **entire raw allocation**, including header and padding, rather than a blob
payload. The logs identify this fallback and any checks that cannot be performed safely (including
an unsupported checksum algorithm). Invalid user-key metadata is logged and omitted.

This option is diagnostic only: a successful response does not imply intact data, and no data is
repaired or modified. Without debug mode, validation failures return HTTP 500. Actual storage read
failures still return HTTP 500 in debug mode; missing shards/blobs return HTTP 404; malformed
parameters return HTTP 400; and a shutting-down replica returns HTTP 503. Debug reads may proceed
when the replica is not ready for traffic, as long as the local index and data are readable.

## GC blob copy concurrency

`hs_backend_config.gc_max_outstanding_blobs_per_task` limits the number of in-flight blob copies
per normal GC or eGC task. The default is `4`. A value of `0` logs a warning and uses `1`.
A slot is acquired before allocating the blob buffer and released after the read, verification,
write and GC index update complete, including failure paths. Each completion allows the next blob
to be submitted; the task still waits for all submitted copies before checking their results.

This is a per-task limit, not a per-device IO or bandwidth limit. Concurrent GC tasks each have
their own allowance; index scans and checkpoint flushes are not covered.

## Contributing to This Project
We welcome contributions. If you find any bugs, potential flaws and edge cases, improvements, new feature suggestions or
discussions, please submit issues or pull requests.

Contact
Brian Szmyd bszmyd@ebay.com

## License Information
Copyright 2023 eBay Inc.

Primary Author: [Brian Szmyd](https://github.com/szmyd)

Primary Developers:
[Ravi Nagarjun Akella](https://github.com/raakella1),
[Harihara Kadayam](https://github.com/hkadayam),
[Yaming Kuang](https://github.com/yamingk),
[Zichang Lai](https://github.com/zichanglai),
[Sanal Pillai](https://github.com/sanebay),
[Jackson Yao](https://github.com/JacksonYao287)

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the
License. You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0.

Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific
language governing permissions and limitations under the License.