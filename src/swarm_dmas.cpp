#include <fstream>
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <simgrid/s4u/Host.hpp>
#include <wrench.h>

#include "agents/HeartbeatMonitorAgent.h"
#include "agents/JobLifecycleTrackerAgent.h"
#include "agents/JobSchedulingAgent.h"
#include "agents/ResourceSwitchingAgent.h"
#include "agents/WorkloadCentralizedSubmissionAgent.h"
#include "agents/WorkloadSubmissionAgent.h"
#include "info/HPCSystemDescription.h"
#include "policies/CentralizedSchedulingPolicy.h"
#include "policies/SchedulingPolicy.h"

// Size (in bytes) of the control messages exchanged by WRENCH services
constexpr int WRENCH_CONTROL_MESSAGE_SIZE = 1024;

WRENCH_LOG_CATEGORY(swarm_dmas, "Log category for SWARM Distributed Multi-Agent Scheduling simulator");

int main(int argc, char** argv)
{
  // Parse command-line arguments
  if (argc < 2) {
    std::cerr << "Usage: " << argv[0]
              << " <experiment_description.json>"
                 "[--log=workload_submission_agent.t:info]"
                 "[--log=job_lifecycle_tracker_agent.t:info]"
                 "[--log=job_scheduling_agent.t::info]"
              << std::endl;
    exit(1);
  }

  // Parse the experiment description JSON file
  std::ifstream file(argv[1]);
  if (!file.is_open()) {
    std::cerr << "Failed to open file: " << argv[1] << std::endl;
    exit(1);
  }

  nlohmann::json j;
  file >> j;

  std::string platform                 = j["platform"];
  std::string workload                 = j["workload"];
  bool centralized_submission          = j.value("centralized_submission", false);
  std::string centralized_policy       = j.value("centralized_policy", "");
  std::string decentralized_policy     = j.value("decentralized_policy", "PureLocal");
  std::string decentralized_bidder     = j.value("decentralized_bidder", "");
  std::string bidder_prompt_file       = j.value("bidder_prompt_file", "");
  if (!bidder_prompt_file.empty()) {
    std::error_code ec;
    std::filesystem::path prompt_path(bidder_prompt_file);
    if (!std::filesystem::exists(prompt_path, ec) && prompt_path.is_relative()) {
      auto experiment_path      = std::filesystem::absolute(std::filesystem::path(argv[1]), ec);
      auto experiment_dir       = experiment_path.parent_path();
      auto from_experiment      = experiment_dir / prompt_path;
      auto executable_path      = std::filesystem::absolute(std::filesystem::path(argv[0]), ec);
      auto executable_dir       = executable_path.parent_path();
      auto from_repo_parent     = executable_dir.parent_path() / prompt_path;
      auto from_current_parent  = std::filesystem::current_path(ec).parent_path() / prompt_path;

      if (std::filesystem::exists(from_experiment, ec))
        prompt_path = from_experiment;
      else if (std::filesystem::exists(from_repo_parent, ec))
        prompt_path = from_repo_parent;
      else if (std::filesystem::exists(from_current_parent, ec))
        prompt_path = from_current_parent;
    }
    bidder_prompt_file = prompt_path.string();
  }
  double heartbeat_period              = j["heartbeat_period"].get<double>();
  double heartbeat_expiration          = j["heartbeat_expiration"].get<double>();
  // Optional: when absent or empty, no hardware failure is simulated
  std::string hardware_failure_profile = j.value("hardware_failure_profile", "");
  // Lower bound f_min of the fraction f_j of its scaled walltime used by each job (f_j is drawn uniformly in [f_min, 1))
  double runtime_fraction_lower_bound = j.value("runtime_fraction_lower_bound", 0.3);
  if (runtime_fraction_lower_bound < 0 || runtime_fraction_lower_bound >= 1) {
    std::cerr << "runtime_fraction_lower_bound must be in [0, 1)" << std::endl;
    exit(1);
  }

  // Initialize the simulation.
  auto simulation = wrench::Simulation::createSimulation();
  // Always enable link shutdowns, with non-zero WRENCH control messages (a requirement of WRENCH). Messages then go
  // through the network, so that runs with and without link failures are directly comparable (same message timings).
  std::vector<std::string> args(argv, argv + argc);
  if (std::find(args.begin(), args.end(), "--wrench-link-shutdown-simulation") == args.end())
    args.emplace_back("--wrench-link-shutdown-simulation");
  if (std::none_of(args.begin(), args.end(),
                   [](const std::string& a) { return a.rfind("--wrench-default-control-message-size", 0) == 0; }))
    args.emplace_back("--wrench-default-control-message-size=" + std::to_string(WRENCH_CONTROL_MESSAGE_SIZE));
  std::vector<char*> wrench_argv;
  for (auto& a : args)
    wrench_argv.push_back(a.data());
  int wrench_argc = static_cast<int>(wrench_argv.size());
  simulation->init(&wrench_argc, wrench_argv.data());
  // Override WRENCH log formatting
  xbt_log_control_set("root.fmt=[%12.6r]%e[%43a]%e[%26h]%e%e%m%n");

  // Instantiate the simulated platform
  simulation->instantiatePlatform(platform);

  // Instantiate a job lifecycle tracker that will be notified at the different stages of a job lifecycle
  auto job_lifecycle_tracker_agent = simulation->add(new wrench::JobLifecycleTrackerAgent("ASCR.doe.gov", workload));

  // Retrieve the different HPC systems from the platform description
  // Create the networks of job scheduling and hearbeat monitor agents
  std::vector<std::shared_ptr<wrench::JobSchedulingAgent>> job_scheduling_agent_network;
  std::vector<std::shared_ptr<wrench::HeartbeatMonitorAgent>> heartbeat_monitor_agent_network;
  // HPC systems whose compute nodes can be shut down by the resource switching agent
  std::map<std::string, wrench::ResourceSwitchingAgent::ManagedSystem> managed_systems;
  for (const auto& [system_name, host_list] : wrench::Simulation::getHostnameListByCluster()) {
    // Create the HPCSystemDescription
    auto system_description = HPCSystemDescription::create(system_name, host_list);

    // Instantiate a batch compute service on the computes node of this HPC system
    auto head_node = host_list.front();
    std::vector<std::string> compute_nodes(host_list.begin() + 1, host_list.end());
    auto batch_service = simulation->add(new wrench::BatchComputeService(
        head_node, compute_nodes, "",
        {{wrench::BatchComputeServiceProperty::BATCH_SCHEDULING_ALGORITHM, "conservative_bf"}, {}}));

    // Create a Scheduling Policy for this simulation run
    // In centralized mode, use PureLocal since the centralized agent already made the decision
    auto scheduling_policy =
        centralized_submission ? SchedulingPolicy::create_scheduling_policy("PureLocal", "", "", runtime_fraction_lower_bound)
                   : SchedulingPolicy::create_scheduling_policy(decentralized_policy, decentralized_bidder,
                                         bidder_prompt_file, runtime_fraction_lower_bound);

    // Instantiate a job scheduling agent on the head node of this HPC system
    auto new_agent = simulation->add(
        new wrench::JobSchedulingAgent(head_node, system_description, scheduling_policy, batch_service,
                                       runtime_fraction_lower_bound));
    new_agent->setDaemonized(true);
    // Allow this agent to notify the job lifecycle tracker
    new_agent->set_job_lifecycle_tracker(job_lifecycle_tracker_agent);
    // Add the new agent to the network
    job_scheduling_agent_network.push_back(new_agent);
    // Let the resource switching agent shut down compute nodes of this system (and notify its scheduling agent)
    managed_systems[system_name] = {batch_service, head_node, compute_nodes, new_agent};

    // Instantiate a heartbeat monitor agent on the head node of this HPC system
    auto new_hb_agent = simulation->add(
        new wrench::HeartbeatMonitorAgent(head_node, new_agent, heartbeat_period, heartbeat_expiration));
    new_hb_agent->setDaemonized(true);
    // Attach the heartbeat monitor to the job scheduling agent
    // Add the new agent to the network
    heartbeat_monitor_agent_network.push_back(new_hb_agent);
  }

  // Assign the network to the scheduling policy for each agent
  for (const auto& agent : job_scheduling_agent_network)
    agent->set_scheduling_policy_network(job_scheduling_agent_network);

  // Let the heartbeat monitor agents know each others
  for (const auto& src : heartbeat_monitor_agent_network)
    for (const auto& dst : heartbeat_monitor_agent_network)
      if (src != dst)
        src->add_heartbeat_monitor_agent(dst);

  // Instantiate a resource switching agent that replays the hardware failure profile, if any
  if (!hardware_failure_profile.empty()) {
    auto resource_switching_agent = simulation->add(
        new wrench::ResourceSwitchingAgent("ASCR.doe.gov", managed_systems, hardware_failure_profile,
                                           heartbeat_period + heartbeat_expiration));
    resource_switching_agent->setDaemonized(true);
  }

  // Instantiate a workload submission agent that will generate jobs and assign jobs to scheduling agents
  if (centralized_submission) {
    // The centralized Claude bidder needs the same configured prompt as decentralized Python bidders.
    auto centralized_scheduling_policy = std::make_shared<CentralizedSchedulingPolicy>(centralized_policy,
                                               bidder_prompt_file,
                                               runtime_fraction_lower_bound);
    auto workload_submission_agent     = simulation->add(new wrench::WorkloadCentralizedSubmissionAgent(
        "ASCR.doe.gov", workload, job_scheduling_agent_network, centralized_scheduling_policy));
    workload_submission_agent->set_job_lifecycle_tracker(job_lifecycle_tracker_agent);
  } else {
    auto workload_submission_agent =
        simulation->add(new wrench::WorkloadSubmissionAgent("ASCR.doe.gov", workload, job_scheduling_agent_network));
    workload_submission_agent->set_job_lifecycle_tracker(job_lifecycle_tracker_agent);
  }

  // Launch the simulation. This call only returns when the simulation is complete
  try {
    simulation->launch();
    return 0;
  } catch (std::runtime_error& e) {
    std::cerr << "Exception: " << e.what() << std::endl;
    return 1;
  }
}
