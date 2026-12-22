# JSON platform loader

This directory builds the JSON platform loader of
[NRTWsim-platform-generator](https://github.com/frs69wq/NRTWsim-platform-generator)
as `libswarm_platform.so`, together with the SWARM integration checks below.

## Source provenance

`json_platform_loader.cpp` is a verbatim copy of the loader in
`~/ORNL/NRTWsim-platform-generator`, including its not yet committed host memory,
cluster properties, name checks, and gateway zone changes. Once these changes are
committed upstream, record the commit here and keep the file identical to it.
Its copyright notices are retained and its LGPL 2.1 license is in
`COPYING.LESSER`.

## RAM and cluster properties

`clusters[].node.memory_gb` and `storage_systems[].server_memory_gb` optionally
set host RAM, as positive integer decimal GB. The loader sets the
WRENCH-recognized host property `mem`, for example `256GB`. Documents without
RAM keep their previous behavior; the population generator requires explicit
RAM in all current profiles.

`clusters[].properties` is an optional object of string values applied to the
cluster zone. Generated compute zones use `memory_amount_in_gb` for memory per
compute node. The runner's memory metadata check verifies that it equals
`node.memory_gb`. Role/site/cluster identity properties are kept separate from
host RAM. See the parent README for units and scope.

## Gateway zones

A facility with WAN access names a gateway zone, and reaches it through ordinary
routes, for example:

```json
"gateway_zone": "facility_ATLA_gateway",
"routes": [
  {"src": "facility_ATLA_control", "dst": "facility_ATLA_gateway",
   "links": ["local_ATLA_wan_access"]},
  {"src": "cluster_ATLA_small_1_compute", "dst": "facility_ATLA_gateway",
   "links": ["local_ATLA_cluster_ATLA_small_1_management_cluster_ATLA_small_1_compute",
             "local_ATLA_facility_ATLA_control_cluster_ATLA_small_1_management",
             "local_ATLA_wan_access"]}
]
```

The loader creates the gateway zone as a child of the facility, places the
facility router (`<facility>_router`) in it, and makes that router the
facility's gateway, as `g5k.xml` does in SimGrid's examples. Each route lists
the local path to the control-host zone followed by the shared access link,
defined once in the facility's `links`. The control-host zone is a network
junction; traffic does not execute on the control host or involve its facility
agent. Loading fails if a facility zone has no route to the gateway zone, or if
the gateway zone name is already used.

All routes are symmetric. Local child-to-child routes keep their original
paths. Top-level physical WAN links and routes are unchanged. No pair-specific
virtual WAN resources, extra hosts, or extra disks are created.

Routing through a gateway placed in a child zone needs SimGrid master (commit
17c1e51725 or later), which fixes `NetZoneImpl::get_global_route_with_netzones`
for that case. With SimGrid 4.1.1, computing the first route between two
facilities fails with the assertion `No default gateway has been defined for
NetZone ...`. Host-to-host route
tests check link order, link object identity, and latency in both directions.

## Build and check

From the repository root, using your installed dependency prefixes:

```bash
cmake -S platform_generation/loader -B build/facility-loader \
  -DSIMGRID_PATH=/path/to/simgrid-install \
  -DFSMOD_PATH=/path/to/fsmod-install \
  -DCMAKE_PREFIX_PATH=/path/to/dependency-prefix
cmake --build build/facility-loader -j 2
ctest --test-dir build/facility-loader --output-on-failure
```

Use `-DCMAKE_CXX_COMPILER` to select the compiler matching your dependencies if
needed. Some Conda installations also require
`-DCMAKE_EXE_LINKER_FLAGS=-Wl,-rpath-link,/path/to/dependency-prefix/lib`.
These checks expect the generated ATLA/DALL and ATLA/CLEM fixtures; see the
generation commands in the parent README. `SWARM_TEST_PLATFORM` and
`SWARM_MULTIHOP_TEST_PLATFORM` can override their respective paths.
The full 27-facility fixture is selected by `SWARM_FULL_TEST_PLATFORM`.

Each fixture receives the resource audit, all directed host-route checks,
round-trip transfers, remote filesystem I/O, separate-client file sharing,
and malformed gateway checks. The multi-hop fixture additionally checks two
independent flows sharing the unchanged 40 Gbps CLEM/WASH physical link.
Both flows reference that same link object, and slower completion plus bounded
aggregate bandwidth confirms actual contention. Payload byte counts are
simulated, so the contention test does not allocate multi-gigabyte buffers.
Both contention tests use `--cfg=network/TCP-gamma:1073741824` (a simulated 1 GiB
maximum TCP window). SimGrid's default 4 MiB window limits individual flows
below the physical bottleneck on this high-latency path. The larger window
isolates link sharing; it is a test transport assumption, not a change to any
generated host, storage, bandwidth or latency definition. Communication and
storage checks outside the contention tests use default transport settings.

The full-platform suite repeats the resource and route audits on all 27
facilities, adds a long-distance round trip, and remotely exercises every
facility controller and all facility-shared/scratch filesystems. To run only
those checks:

```bash
ctest --test-dir build/facility-loader -R '^full_' --output-on-failure
```

`full_cross_facility_pair_contention` uses the unchanged full platform to run
ATLA-to-CLEM and DALL-to-CLEM transfers through the shared 40 Gbps WASH/CLEM
physical resource. Each transfer has its own isolated baseline. Two actors then
start simultaneously at a barrier, record their individual completion times,
and verify that both slow down. Aggregate throughput, including latency, must
remain below the physical link capacity. The probe checks actual link object
identity and distinct facility pairs before measuring. To run this case alone:

```bash
ctest --test-dir build/facility-loader -R '^full_cross_facility_pair_contention$' --output-on-failure
```

`tests/check_full_platform.py` uses the generated role mappings to select
clients in other facilities and saves per-case output plus a structured
`remote-coverage.json` under the build tree. That coverage check uses default
transport settings. No generated resource definitions are changed by any test.

```bash
PLATFORM_CONFIG="$PWD/platform_generation/generated/two_facilities/fabric_platform.json" \
/path/to/simgrid_platform_inspector \
  --platform "$PWD/build/facility-loader/libswarm_platform.so" \
  --show_hosts --show_disks --show_links --show_routes all
```

On Linux the loader is linked with `NODELETE`, keeping its code and FSMod mapped
through engine cleanup. Unlike the NRTWsim build, this build does not require
FSMod preloading in the Inspector. The integration probe links
FSMod directly. Client filesystem tests resolve handles from storage zones by
stable ID: actor-local filesystem discovery remains unchanged. I/O checks model
byte counts and occupancy, not real file contents or SWARM agent deployment.
