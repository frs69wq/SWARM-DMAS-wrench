#ifndef RESOURCE_SWITCHING_AGENT_H
#define RESOURCE_SWITCHING_AGENT_H

#include <nlohmann/json.hpp>
#include <set>
#include <simgrid/s4u.hpp>
#include <wrench-dev.h>

namespace wrench {

class JobSchedulingAgent;

/**
 * @brief An agent that replays a hardware failure profile. At given dates, it shuts down a fraction of the compute
 *        nodes of an HPC system and, optionally, brings them back later. Compute nodes are shut down through the
 *        reclaimHosts()/releaseHosts() API of the BatchComputeService managing them, which:
 *          - kills the jobs running on any of the shut down nodes (CompoundJobFailedEvent with a JobKilled cause),
 *          - fails the queued jobs that ask for more nodes than remain up (NotEnoughResourcesForJob cause),
 *          - makes these nodes unavailable to the batch scheduler until they are released.
 */
class ResourceSwitchingAgent : public ExecutionController {
public:
  /** @brief What the agent needs to know about an HPC system to shut down some of its nodes */
  struct ManagedSystem {
    std::shared_ptr<BatchComputeService> batch_compute_service;
    std::string head_node;
    std::vector<std::string> compute_nodes;
    // Notified each time compute nodes are shut down or brought back, so that it can bid and decide accordingly
    std::shared_ptr<JobSchedulingAgent> job_scheduling_agent;
  };

  ResourceSwitchingAgent(const std::string& hostname, const std::map<std::string, ManagedSystem>& systems,
                         const std::string& failure_profile, double max_failure_detection_time)
      : ExecutionController(hostname, "resource_switching_agent")
      , systems_(systems)
      , max_failure_detection_time_(max_failure_detection_time)
  {
    compute_inter_site_links(hostname);
    parse_failure_profile(failure_profile);
  }

private:
  enum class ResourceType { CLUSTER, LINK };

  struct FailureEvent {
    ResourceType type;
    std::string resource;
    double fraction = 1.0;
    double off_time;
    double on_time = -1.0; // < 0 means the resource never comes back
    // Compute nodes actually shut down by this event (filled at off_time, needed to release the very same set)
    std::set<std::string> nodes_off;
  };

  std::map<std::string, ManagedSystem> systems_;
  std::vector<FailureEvent> failure_events_;
  // Compute nodes currently shut down, per HPC system (overlapping events cannot reclaim the same node twice)
  std::map<std::string, std::set<std::string>> nodes_currently_off_;
  // Links that can be turned off: those between HPC systems (and the host of this agent), not inside an HPC system
  std::set<std::string> inter_site_links_;
  // A link must be off for longer than this for its failure to be detected through heartbeats
  double max_failure_detection_time_;

  void compute_inter_site_links(const std::string& hostname);

  void parse_failure_profile(const std::string& json_file);
  void schedule_events();
  void turn_off(FailureEvent& event);
  void turn_on(FailureEvent& event);
  int main() override;
};

} // namespace wrench

#endif // RESOURCE_SWITCHING_AGENT_H
