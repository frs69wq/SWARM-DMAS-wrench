#ifndef JOB_SCHEDULING_AGENT_H
#define JOB_SCHEDULING_AGENT_H

#include <memory>
#include <wrench-dev.h>

#include "info/HPCSystemDescription.h"
#include "info/JobDescription.h"
#include "policies/SchedulingPolicy.h"

namespace wrench {

class JobLifecycleTrackerAgent;
class HeartbeatMonitorAgent;

/**
 *  @brief An execution controller implementation
 */
class JobSchedulingAgent : public ExecutionController {
  std::shared_ptr<HPCSystemDescription> hpc_system_description_;
  std::shared_ptr<SchedulingPolicy> scheduling_policy_;
  std::shared_ptr<JobManager> job_manager_;

  std::shared_ptr<BatchComputeService> batch_compute_service_;
  double runtime_fraction_lower_bound_;
  std::shared_ptr<JobLifecycleTrackerAgent> tracker_;
  std::shared_ptr<HeartbeatMonitorAgent> heartbeat_monitor_;

  std::unordered_map<int, std::map<std::shared_ptr<JobSchedulingAgent>, std::pair<double, double>>> all_bids_;

  // What is reported in the START event of a job, filled when the job is built and when it actually starts
  struct JobStartInfo {
    double start_time = -1.0;
    std::string node_list;
    double runtime_fraction;
    double runtime;
    double estimated_runtime;
  };
  std::unordered_map<int, JobStartInfo> job_start_info_;

  int main() override;
  void processEventCustom(const std::shared_ptr<CustomEvent>& event) override;
  void processEventCompoundJobCompletion(const std::shared_ptr<CompoundJobCompletedEvent>& event) override;
  void processEventCompoundJobFailure(const std::shared_ptr<CompoundJobFailedEvent>& event) override;
  void processEventTimer(const std::shared_ptr<wrench::TimerEvent>& event) override;
  void build_and_submit_job(int job_id, const std::shared_ptr<JobDescription>& job_description);
  void send_start_event(int job_id);

public:
  JobSchedulingAgent(const std::string& hostname, const std::shared_ptr<HPCSystemDescription>& hpc_system_description,
                     const std::shared_ptr<SchedulingPolicy>& scheduling_policy,
                     const std::shared_ptr<BatchComputeService>& batch_compute_service,
                     double runtime_fraction_lower_bound)
      : ExecutionController(hostname, "job_scheduling_agent")
      , hpc_system_description_(hpc_system_description)
      , scheduling_policy_(scheduling_policy)
      , batch_compute_service_(batch_compute_service)
      , runtime_fraction_lower_bound_(runtime_fraction_lower_bound)
  {
  }

  void set_scheduling_policy_network(const std::vector<std::shared_ptr<wrench::JobSchedulingAgent>>& network)
  {
    scheduling_policy_->set_job_scheduling_agent_network(network);
  }
  const std::shared_ptr<HPCSystemDescription>& get_hpc_system_description() const { return hpc_system_description_; }
  // Called by the ResourceSwitchingAgent each time compute nodes of this HPC system are shut down or brought back
  void set_num_compute_nodes_down(size_t num_nodes_down);

  const std::shared_ptr<BatchComputeService>& get_batch_compute_service() const { return batch_compute_service_; }

  void set_job_lifecycle_tracker(std::shared_ptr<JobLifecycleTrackerAgent> tracker) { tracker_ = tracker; }
  void set_heartbeat_monitor(std::shared_ptr<HeartbeatMonitorAgent> monitor) { heartbeat_monitor_ = monitor; }
  void mark_agent_as_failed(std::shared_ptr<JobSchedulingAgent> agent);
  const std::string& get_hpc_system_name() const { return hpc_system_description_->get_name(); }
};

} // namespace wrench
#endif // JOB_SCHEDULING_AGENT_H
