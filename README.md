# SWARM-DMAS-wrench

**SWARM-DMAS-wrench** is a simulation framework built on top of WRENCH for evaluating decentralized meta-scheduling algorithms in distributed computing environments.

---

## 📁 Codebase Organization

```text
SWARM-DMAS-wrench/ 
 ├── include/
 ├── src/
 │ ├── agents/       # Custom WRENCH agents (e.g., job scheduling, hearbeat monitor, workload submission)
 │ ├── info/         # Data structures (Job and system descriptions, system status, job lifecycle)
 │ ├── policies/     # Scheduling policies (e.g., Local, Random, External Python Scripts)
 │ ├── utils/        # Utility functions
 ├── data_generation/
 │ ├── data/ # Workload traces and input datasets 
 │ └── scripts/ # Scripts to generate synthetic workloads 
 ├── hardware_failure_profiles/ 
 │ └── 
 ├── experiments/ 
 │ └── 
 ├── platforms/ 
 │ └── AmSC.xml # Platform description (resources, links, latencies)
 ├── python_scripts/ 
 │ └──  
 └── swar_dmas.cpp # Entry point for simulation
 
```

 ---

## 🛠️ Installation

### Prerequisites

- C++17 compiler (e.g., `g++`, `clang++`)
- WRENCH installed and configured
- CMake ≥ 3.10
- Boost libraries

### Build Instructions

```bash
git clone https://github.com/frs69wq/SWARM-DMAS-wrench.git
cd SWARM-DMAS-wrench
mkdir build && cd build
cmake ..
make -j
cd ..
```

## 🚀 Running the Simulation

To run the simulation:

```bash
cd build
./swarm_dmas experiments/scenario.json
```
A JSOn file describing an experimental scenario is structured as follows:

```json
{
    "workload": "workloads/heterogeneous_mix_10.json",
    "platform": "platforms/AmSC.xml",
    "policy": "PythonBidding",
    "bidder": "python_scripts/random_bidder.py",
    "hearbeat_period": 5,
    "heartbeat_expiration": 15,
    "hardware_failure_profile": "hardware_failure_profiles/test.json"
}
```

The optional `hardware_failure_profile` parameter enables the resource switching agent. When it is absent or empty, no
hardware failure is simulated. A profile is a JSON list of events:

```json
[
    {"type": "cluster", "resource": "Andes", "fraction": 0.5, "off_time": 3600.0, "on_time": 36000.0},
    {"type": "cluster", "resource": "Frontier", "fraction": 0.3, "off_time": 7200.0}
]
```

At `off_time`, `ceil(fraction * #compute nodes)` nodes of the `resource` HPC system are shut down, using the
`reclaimHosts()` feature of WRENCH batch compute services. They come back at `on_time` if given, and never otherwise.
Shutting down nodes kills the jobs running on any of them and fails the queued (or later submitted) jobs that ask for
more nodes than remain up. These jobs are `FAILED` in the results, with the corresponding `FailureCause` (and, for killed jobs, the
actual start time and node list). The job scheduling agent of the system is notified right away: while nodes are down,
the system description given to bidders and used by acceptance tests has `num_nodes` set to the number of nodes up, and
an additional `num_nodes_down` field (the total number of nodes is their sum). Jobs that cannot fit on the nodes up are thus `REJECTED` with a specific
`FailureCause`. Without any node down, bidders get exactly the same input as before. Nodes are
picked deterministically, from the end of the node list, among those that are still up. See
`experiments/test_node_failures.json` for a complete scenario.

A `link` event (no `fraction`) turns an inter-site link off at `off_time`, and back on at `on_time` if given. Only the
links between HPC systems (and the host of the submission agents) can be turned off, e.g., `Aurora_link` or
`ALCF_OLCF_link`, not those inside a cluster: losing a compute node is modeled by `cluster` events. The inter-site
links of the platform are listed at startup with `--log=resource_switching_agent.t:info`. While a link is off:
  - Messages that go through the network and cross it are lost: job descriptions and bids broadcast between job
    scheduling agents, heartbeats, jobs dispatched by the centralized submission agent. 0-byte messages never go
    through the network in SimGrid: initial (local) job submissions and job lifecycle tracking events always arrive.
  - Heartbeat monitors detect that the agents across the link stopped sending heartbeats (after `heartbeat_expiration`
    seconds), and notify their job scheduling agent. It stops waiting for the bids of these agents, and stops sending
    them job descriptions. When heartbeats come back, these agents are considered again for the forthcoming jobs.
  - The centralized submission agent only considers the systems it can reach, and selects another system if the one it
    selected cannot be reached anymore when dispatching the job.

In the decentralized mode, the agent a job is submitted to (its leader) is the only one that decides where the job
runs. It broadcasts the job description to the agents it considers as healthy, which all bid on it. Bids are sent to
all the agents, not only to the leader, so that another agent can take over the decision if the leader fails:
  - The leader decides once it has the bids of all the agents it considers as healthy (agents detected as failed in the
    meantime are not waited for), and broadcasts its decision. The winner acknowledges it.
  - When an agent detects that the leader of a pending job failed, the first healthy agent in the network order (as
    seen by this agent) takes over, waits for the bids it can still get, and decides.
  - If the winner fails before acknowledging, the decider removes its bid and decides again.
  - A system that is cut off from all the others thus places the jobs submitted to it by itself.

A link must be off for longer than `heartbeat_period + heartbeat_expiration`, otherwise lost bids could go unnoticed.
Simulating link failures requires the `--wrench-link-shutdown-simulation` flag of WRENCH, and non-zero WRENCH control
messages (`--wrench-default-control-message-size`, 1024 bytes by default). Both are always set, so that runs with and
without link failures are directly comparable. This protocol is not a consensus: an agent cannot distinguish a failed
agent from one it cannot reach. When reachability is not transitive (e.g., `ALCF_OLCF_link` down), two agents may thus
take over the same job, or disagree on who the successor is, and both decide to run it. Only the first decision is
accounted for, and the run summary reports `DuplicateDecisions`. Jobs submitted to a failed agent are lost. See
`experiments/test_link_failures.json` for a complete scenario.

The optional `runtime_fraction_lower_bound` parameter (f_min, default 0.3) controls job runtimes. Each job j uses a
fraction f_j, drawn uniformly in [f_min, 1) from its job id, and runs for
`walltime / speedup + f_j * (walltime - walltime / speedup)`. The batch schedulers still see the requested walltime.
f_min is also passed to the bidders, which estimate the expected runtime by replacing f_j with its mean f_hat = (1 + f_min) / 2.
The result files record f_j (`RuntimeFraction`), the actual runtime (`Runtime`), and this expected runtime on the
system that ran the job (`EstimatedRuntime`), for every policy.
`NumTopBids` is the number of systems that shared the highest bid for a job: when it is above 1, the tie-breaker
decided the placement. The run summary (on stderr) reports how many placements the tie-breaker decided.

## 🧠 Agent Roles (in src/agents/)
Each agent extends WRENCH's simulation API to implement custom behaviors.

TBD


## 📊 Policy Roles (in src/policies/)
Policies define the decision-making logic used by the meta-scheduler or local schedulers.

 - PureLocal: Jobs are scheduled only on the system where they were submitted (baseline).
 - RandomBidding: Jobs are randomly assigned to another system.
 - PythonBidding:
    - ``llm_claude_bidder.py``
