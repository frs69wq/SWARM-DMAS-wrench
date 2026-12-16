#include <algorithm>
#include <fstream>
#include <iostream>
#include <nlohmann/json.hpp>

#include "agents/JobSchedulingAgent.h"
#include "info/HPCSystemDescription.h"
#include "info/JobDescription.h"
#include "info/JobLifecycle.h"
#include "utils/utils.h"

XBT_LOG_EXTERNAL_CATEGORY(swarm_dmas);

using json = nlohmann::json;

template <typename T>
std::shared_ptr<std::vector<std::shared_ptr<T>>>
load_objects_from_json(const std::string& filename,
                       const std::function<std::shared_ptr<T>(const nlohmann::json&)>& constructor)
{
  auto result = std::make_shared<std::vector<std::shared_ptr<T>>>();
  std::ifstream file(filename);

  if (!file.is_open()) {
    std::cerr << "Failed to open file: " << filename << std::endl;
    return result;
  }

  nlohmann::json j;
  file >> j;

  for (const auto& item : j)
    result->push_back(constructor(item));

  return result;
}

std::shared_ptr<std::vector<std::shared_ptr<JobDescription>>> extract_job_descriptions(const std::string& filename)
{
  return load_objects_from_json<JobDescription>(filename, [](const nlohmann::json& item) {
    return std::make_shared<JobDescription>(
        item.at("JobID").get<int>(), item.at("UserID").get<int>(), item.at("GroupID").get<int>(),
        JobDescription::string_to_job_type(item.at("JobType").get<std::string>()),
        item.at("SubmissionTime").get<double>(), item.at("Walltime").get<sg_size_t>(), item.at("Nodes").get<size_t>(),
        item.at("RequestedGPU").get<bool>(), item.at("MemoryGB").get<double>(),
        item.at("RequestedStorageGB").get<double>(), item.at("HPCSite").get<std::string>(),
        item.at("HPCSystem").get<std::string>());
  });
}

std::shared_ptr<std::vector<std::shared_ptr<JobLifecycle>>> create_job_lifecycles(const std::string& filename)
{
  return load_objects_from_json<JobLifecycle>(filename, [](const nlohmann::json& item) {
    return std::make_shared<JobLifecycle>(item.at("JobID").get<int>(), item.at("HPCSystem").get<std::string>(),
                                          item.at("SubmissionTime").get<double>());
  });
}

size_t get_number_of_available_nodes_on(const std::shared_ptr<wrench::BatchComputeService>& batch)
{
  size_t total_number_of_available_nodes = 0;
  auto num_idle_core_map                 = batch->getPerHostNumIdleCores(false);
  // all nodes/hosts are declare as having only 1 core. Simple sum will do
  for (auto const& [host, idle_cores] : num_idle_core_map)
    total_number_of_available_nodes += idle_cores;
  return total_number_of_available_nodes;
}

double get_job_start_time_estimate_on(const std::shared_ptr<JobDescription>& job_description,
                                      const std::shared_ptr<wrench::BatchComputeService>& batch)
{
  // Fake a Wrench job to get an estimate of the job starting time on that batch compute service
  std::tuple<std::string, unsigned long, unsigned long, sg_size_t> wrench_job_description = {
      std::to_string(job_description->get_job_id()), job_description->get_num_nodes(), 1 /*num_cores*/,
      job_description->get_walltime()};
  auto current_job_start_time_estimate = batch->getStartTimeEstimates({wrench_job_description});
  return current_job_start_time_estimate.begin()->second;
}

size_t get_queue_length(const std::shared_ptr<wrench::BatchComputeService>& batch)
{
  return batch->getQueue().size();
}

int do_not_pass_acceptance_tests(const std::shared_ptr<JobDescription>& job_description,
                                 const std::shared_ptr<HPCSystemDescription>& hpc_system_description)
{
  int do_pass = 0;
  if (job_description->needs_gpu() && not hpc_system_description->has_gpu())
    do_pass = 1;

  if (job_description->get_num_nodes() > hpc_system_description->get_num_nodes())
    do_pass = (job_description->get_num_nodes() >
               hpc_system_description->get_total_num_nodes())
                  ? 2
                  : 4; // would fit if all the compute nodes were up

  if (job_description->get_requested_memory_gb() >
      (hpc_system_description->get_num_nodes() * hpc_system_description->get_memory_amount_in_gb()))
    do_pass = (job_description->get_requested_memory_gb() >
               (hpc_system_description->get_total_num_nodes() *
                hpc_system_description->get_memory_amount_in_gb()))
                  ? 3
                  : 5; // would fit if all the compute nodes were up

  // TODO add test for storage

  return do_pass;
}

std::string get_failure_cause_as_string(int failure_code)
{
  switch (failure_code) {
    case 1:
      return "Job requires GPU while System has none";
      break;
    case 2:
      return "Job requires more nodes than the System has";
      break;
    case 3:
      return "Job requires more memory than the System has";
      break;
    case 4:
      return "Job requires more nodes than the System has up";
      break;
    case 5:
      return "Job requires more memory than the System has up";
      break;
    default:
      return "Unknown failure code";
  }
}

std::string get_failure_cause_as_string(const std::shared_ptr<wrench::FailureCause>& cause)
{
  // Short and CSV-friendly causes for the failures induced by compute nodes being shut down
  if (std::dynamic_pointer_cast<wrench::JobKilled>(cause))
    return "Job killed by a compute node shutdown";
  if (std::dynamic_pointer_cast<wrench::NotEnoughResourcesForJob>(cause))
    return "Job requires more nodes than the System has up";
  if (cause == nullptr)
    return "Unknown failure cause";
  // Generic WRENCH failure: remove double quotes that would break the CSV output
  auto as_string = cause->toString();
  as_string.erase(std::remove(as_string.begin(), as_string.end(), '"'), as_string.end());
  return as_string;
}

std::string
get_all_bids_as_string(const std::map<std::shared_ptr<wrench::JobSchedulingAgent>, std::pair<double, double>>& all_bids)
{
  using BidMap = std::map<std::shared_ptr<wrench::JobSchedulingAgent>, std::pair<double, double>>;
  std::vector<BidMap::const_iterator> ordered_bids;
  for (auto it = all_bids.begin(); it != all_bids.end(); ++it)
    ordered_bids.push_back(it);

  std::sort(ordered_bids.begin(), ordered_bids.end(), [](const auto& a, const auto& b) {
    return a->first->get_hpc_system_name() < b->first->get_hpc_system_name();
  });

  std::ostringstream oss;
  oss << std::fixed << std::setprecision(3) << "\"";
  for (auto it = ordered_bids.begin(); it != ordered_bids.end(); ++it) {
    oss << (*it)->second.first;
    if (std::next(it) != ordered_bids.end())
      oss << ":";
  }
  oss << "\"";
  return oss.str();
}

size_t
count_top_bids(const std::map<std::shared_ptr<wrench::JobSchedulingAgent>, std::pair<double, double>>& all_bids)
{
  if (all_bids.empty())
    return 0;
  auto top_bid = std::max_element(all_bids.begin(), all_bids.end(), [](const auto& a, const auto& b) {
                   return a.second.first < b.second.first;
                 })->second.first;
  return std::count_if(all_bids.begin(), all_bids.end(), [top_bid](const auto& b) { return b.second.first == top_bid; });
}

BidSourceStats& get_bid_source_stats()
{
  static BidSourceStats stats;
  return stats;
}

void record_bid_source(const nlohmann::json& bidder_response, int job_id, const std::string& system_name)
{
  if (!bidder_response.contains("bid_source") || !bidder_response["bid_source"].is_string())
    return; // this bidder does not report where its bids come from
  const auto source = bidder_response["bid_source"].get<std::string>();
  if (source == "llm") {
    get_bid_source_stats().llm_bids++;
  } else if (source == "heuristic_fallback" || source == "error") {
    get_bid_source_stats().fallback_bids++;
    XBT_CWARN(swarm_dmas, "Job #%d: the '%s' bidder fell back to the heuristic: %s", job_id, system_name.c_str(),
              bidder_response.value("fallback_reason", std::string("unknown reason")).c_str());
  } // "infeasible": no LLM call was needed
}

std::string load_bidder_prompt(const std::string& bidder_prompt_file)
{
  if (bidder_prompt_file.empty())
    return "";
  std::ifstream prompt_file(bidder_prompt_file);
  if (!prompt_file.is_open())
    throw std::runtime_error("Failed to open bidder prompt file: " + bidder_prompt_file);
  std::string prompt((std::istreambuf_iterator<char>(prompt_file)), std::istreambuf_iterator<char>());
  if (prompt.empty())
    throw std::runtime_error("Bidder prompt file is empty: " + bidder_prompt_file);
  return prompt;
}

nlohmann::json build_bidder_input(const std::shared_ptr<JobDescription>& job_description,
                                  const std::shared_ptr<HPCSystemDescription>& hpc_system_description,
                                  const std::shared_ptr<HPCSystemStatus>& hpc_system_status,
                                  double runtime_fraction_lower_bound, const std::string& bidder_prompt)
{
  nlohmann::json input;
  input["job_description"]              = job_description->to_json();
  input["hpc_system_description"]       = hpc_system_description->to_json();
  input["hpc_system_status"]            = hpc_system_status->to_json();
  input["current_simulated_time"]       = wrench::S4U_Simulation::getClock();
  input["runtime_fraction_lower_bound"] = runtime_fraction_lower_bound;
  // Without a prompt, the LLM bidders fall back to the heuristic
  if (!bidder_prompt.empty())
    input["prompt"] = bidder_prompt;
  return input;
}

std::string get_node_list_as_string(const std::map<simgrid::s4u::Host*, std::tuple<unsigned long, sg_size_t>>& resources)
{
  std::vector<int> radicals;
  radicals.reserve(resources.size());
  for (const auto& kv : resources) {
    // Extract the numeric radical from hostname (format: prefix-<radical>.suffix)
    const auto& hostname = kv.first->get_name();
    auto dash_pos        = hostname.rfind('-');
    auto dot_pos         = hostname.find('.', dash_pos);
    radicals.push_back(std::stoi(hostname.substr(dash_pos + 1, dot_pos - dash_pos - 1)));
  }
  // Build compact range string, e.g. "0-4:6-7:11:20-31"
  std::sort(radicals.begin(), radicals.end());
  std::string node_list;
  for (size_t i = 0; i < radicals.size();) {
    if (!node_list.empty())
      node_list += ":";
    size_t j = i;
    while (j + 1 < radicals.size() && radicals[j + 1] == radicals[j] + 1)
      j++;
    node_list += (j > i) ? std::to_string(radicals[i]) + "-" + std::to_string(radicals[j]) : std::to_string(radicals[i]);
    i = j + 1;
  }
  return node_list;
}

bool is_reachable(const simgrid::s4u::Host* src, const simgrid::s4u::Host* dst)
{
  // Like a sender that cannot open a connection: a host is reachable if all the links on the route are on
  std::vector<simgrid::s4u::Link*> route;
  src->route_to(dst, route, nullptr);
  return std::all_of(route.begin(), route.end(), [](const simgrid::s4u::Link* link) { return link->is_on(); });
}
