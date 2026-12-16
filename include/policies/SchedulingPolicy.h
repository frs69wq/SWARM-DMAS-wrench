#ifndef SCHEDULING_POLICY_H
#define SCHEDULING_POLICY_H

#include <algorithm>
#include <memory>
#include <vector>
#include <wrench.h>

#include "info/HPCSystemDescription.h"
#include "info/HPCSystemStatus.h"
#include "info/JobDescription.h"

namespace wrench {
class JobSchedulingAgent;
}

class SchedulingPolicy {
  friend class wrench::JobSchedulingAgent;

  // All the job scheduling agents, and those that currently send heartbeats
  std::vector<std::shared_ptr<wrench::JobSchedulingAgent>> job_scheduling_agent_network_;
  std::vector<std::shared_ptr<wrench::JobSchedulingAgent>> healthy_job_scheduling_agent_network_;
  std::vector<std::shared_ptr<wrench::JobSchedulingAgent>> failed_job_scheduling_agent_network_;

protected:
  const std::vector<std::shared_ptr<wrench::JobSchedulingAgent>>& get_job_scheduling_agent_network()
  {
    return healthy_job_scheduling_agent_network_;
  }
  void mark_agent_as_failed(std::shared_ptr<wrench::JobSchedulingAgent> agent);
  bool is_healthy(const std::shared_ptr<wrench::JobSchedulingAgent>& agent) const
  {
    return std::find(healthy_job_scheduling_agent_network_.begin(), healthy_job_scheduling_agent_network_.end(),
                     agent) != healthy_job_scheduling_agent_network_.end();
  }
  void mark_agent_as_healthy(std::shared_ptr<wrench::JobSchedulingAgent> agent);

public:
  static std::shared_ptr<SchedulingPolicy> create_scheduling_policy(const std::string& policy_name,
                                                                    const std::string& python_script_name,
                                                                    const std::string& bidder_prompt_file,
                                                                    double runtime_fraction_lower_bound);

  void set_job_scheduling_agent_network(const std::vector<std::shared_ptr<wrench::JobSchedulingAgent>>& network)
  {
    job_scheduling_agent_network_         = network;
    healthy_job_scheduling_agent_network_ = network;
  }

  // Agents whose bid a job scheduling agent waits for before determining the winner of a job (when it first hears of
  // this job). By default, all the agents currently considered as healthy.
  virtual std::vector<std::shared_ptr<wrench::JobSchedulingAgent>>
  get_expected_bidders(const std::shared_ptr<wrench::JobSchedulingAgent>& /*self*/)
  {
    return healthy_job_scheduling_agent_network_;
  }

  // Called by the leader of a job (the agent that received its initial submission)
  virtual void broadcast_job_description(const std::shared_ptr<wrench::JobSchedulingAgent>& leader,
                                         const std::shared_ptr<JobDescription>& job_description)           = 0;
  virtual std::pair<double, double> compute_bid(const std::shared_ptr<JobDescription>& job_description,
                                                const std::shared_ptr<HPCSystemDescription>& hpc_system_description,
                                                const std::shared_ptr<HPCSystemStatus>& hpc_system_status) = 0;

  // Bids are sent to all the agents, even those considered as failed (they are lost if unreachable): only the leader
  // of the job decides, but any agent may have to take over if the leader fails
  virtual void broadcast_bid_on_job(const std::shared_ptr<wrench::JobSchedulingAgent>& leader,
                                    const std::shared_ptr<wrench::JobSchedulingAgent>& bidder,
                                    const std::shared_ptr<JobDescription>& job_description, double bid,
                                    double tie_breaker);

  // All the job scheduling agents, in the same order for all the agents (used to determine the successor of a leader)
  const std::vector<std::shared_ptr<wrench::JobSchedulingAgent>>& get_all_job_scheduling_agents() const
  {
    return job_scheduling_agent_network_;
  }

  virtual std::shared_ptr<wrench::JobSchedulingAgent> determine_bid_winner(
      const std::map<std::shared_ptr<wrench::JobSchedulingAgent>, std::pair<double, double>>& all_bids) const = 0;

};
#endif // SCHEDULING_POLICY_H
