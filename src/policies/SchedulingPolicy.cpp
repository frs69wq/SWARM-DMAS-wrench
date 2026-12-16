#include "policies/PureLocalSchedulingPolicy.h"
#include "policies/PythonBiddingSchedulingPolicy.h"
#include "policies/RandomBiddingSchedulingPolicy.h"

#include <stdexcept>

#include "messages/ControlMessages.h"

std::shared_ptr<SchedulingPolicy> SchedulingPolicy::create_scheduling_policy(const std::string& policy_name,
                                                                             const std::string& python_script_name,
                                                                             const std::string& bidder_prompt_file,
                                                                             double runtime_fraction_lower_bound)
{
  if (policy_name == "PureLocal")
    return std::make_shared<PureLocalSchedulingPolicy>();
  else if (policy_name == "RandomBidding")
    return std::make_shared<RandomBiddingSchedulingPolicy>();
  else if (policy_name == "PythonBidding") {
    if (not python_script_name.empty())
      return std::make_shared<PythonBiddingSchedulingPolicy>(python_script_name, bidder_prompt_file,
                                                             runtime_fraction_lower_bound);
    else
      throw std::runtime_error("Python script needed");
  } else
    throw std::invalid_argument("Unknown scheduling policy: " + policy_name);
}

void SchedulingPolicy::mark_agent_as_failed(std::shared_ptr<wrench::JobSchedulingAgent> agent)
{
  if (std::find(healthy_job_scheduling_agent_network_.begin(), healthy_job_scheduling_agent_network_.end(), agent) ==
      healthy_job_scheduling_agent_network_.end())
    return;
  healthy_job_scheduling_agent_network_.erase(
      std::remove(healthy_job_scheduling_agent_network_.begin(), healthy_job_scheduling_agent_network_.end(), agent),
      healthy_job_scheduling_agent_network_.end());
  failed_job_scheduling_agent_network_.push_back(agent);
}

void SchedulingPolicy::mark_agent_as_healthy(std::shared_ptr<wrench::JobSchedulingAgent> agent)
{
  auto it = std::find(failed_job_scheduling_agent_network_.begin(), failed_job_scheduling_agent_network_.end(), agent);
  if (it == failed_job_scheduling_agent_network_.end())
    return;
  failed_job_scheduling_agent_network_.erase(it);
  // Keep the original order of the network, so that broadcasts are sent in the same order as before the failure
  healthy_job_scheduling_agent_network_.clear();
  for (const auto& a : job_scheduling_agent_network_)
    if (std::find(failed_job_scheduling_agent_network_.begin(), failed_job_scheduling_agent_network_.end(), a) ==
        failed_job_scheduling_agent_network_.end())
      healthy_job_scheduling_agent_network_.push_back(a);
}

void SchedulingPolicy::broadcast_bid_on_job(const std::shared_ptr<wrench::JobSchedulingAgent>& leader,
                                            const std::shared_ptr<wrench::JobSchedulingAgent>& bidder,
                                            const std::shared_ptr<JobDescription>& job_description, double bid,
                                            double tie_breaker)
{
  for (const auto& agent : job_scheduling_agent_network_)
    agent->getCommPort()->dputMessage(new wrench::BidOnJobMessage(bidder, job_description, bid, tie_breaker, leader));
}
