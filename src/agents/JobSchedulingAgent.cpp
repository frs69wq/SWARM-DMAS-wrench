#include "agents/JobSchedulingAgent.h"
#include "agents/JobLifecycleTrackerAgent.h"
#include "info/HPCSystemStatus.h"
#include "messages/ControlMessages.h"
#include "utils/runtime_model.h"
#include "utils/utils.h"

#include <cstdint>
#include <functional>
#include <nlohmann/json.hpp>
#include <random>
#include <simgrid/s4u/Host.hpp>
#include <string>
#include <wrench/services/helper_services/action_execution_service/ActionExecutionService.h>

WRENCH_LOG_CATEGORY(job_scheduling_agent, "Log category for JobSchedulingAgent");

namespace wrench {

void JobSchedulingAgent::mark_agent_as_failed(std::shared_ptr<JobSchedulingAgent> agent)
{
  scheduling_policy_->mark_agent_as_failed(agent);
}

void JobSchedulingAgent::set_num_compute_nodes_down(size_t num_nodes_down)
{
  hpc_system_description_->set_num_nodes_down(num_nodes_down);
  WRENCH_INFO("%zu/%zu compute nodes of '%s' are now down", num_nodes_down,
              hpc_system_description_->get_total_num_nodes(),
              hpc_system_description_->get_cname());
}

void JobSchedulingAgent::processEventCustom(const std::shared_ptr<CustomEvent>& event)
{
  auto self = std::static_pointer_cast<JobSchedulingAgent>(shared_from_this());

  // Receive a Job Request message. It can be an initial submission or a forward.
  if (auto job_request_message = std::dynamic_pointer_cast<JobRequestMessage>(event->message)) {
    const auto& job_description = job_request_message->get_job_description();
    auto job_id                 = job_description->get_job_id();
    WRENCH_DEBUG("Received a job request message for Job #%d: %lu compute nodes for %llu seconds", job_id,
                 job_description->get_num_nodes(), job_description->get_walltime());

    if (job_request_message->should_skip_bidding()) {
      // This job was sent by a centralized submission agent - decision already made, submit directly
      WRENCH_DEBUG("Job #%d assigned by centralized scheduler - submitting directly to local batch system", job_id);
      accept_job(job_description, job_request_message->get_bids(), job_request_message->get_num_top_bids());
    } else if (job_request_message->can_be_forwarded()) {
      // Initial submission: this agent is the leader of this job. It waits for the bids and determines the winner.
      know_job(job_description, self);
      auto expected = scheduling_policy_->get_expected_bidders(self);
      expected_bidders_[job_id].insert(expected.begin(), expected.end());
      // Step 1: Broadcast the JobDescription to the network of Job Scheduling Agents
      scheduling_policy_->broadcast_job_description(self, job_description);
      bid_on_job(job_description);
    } else if (know_job(job_description, job_request_message->get_leader())) {
      // Forwarded by the leader of this job: bid on it
      bid_on_job(job_description);
    }
  }

  // Receive a bid for a job. Every agent keeps the bids, in case it has to take over from the leader.
  if (auto bid_on_job_message = std::dynamic_pointer_cast<BidOnJobMessage>(event->message)) {
    const auto& job_description = bid_on_job_message->get_job_description();
    auto job_id                 = job_description->get_job_id();
    auto remote_bidder          = bid_on_job_message->get_bidder();
    auto remote_bid             = bid_on_job_message->get_bid();
    auto remote_tie_breaker     = bid_on_job_message->get_tie_breaker();

    // A bid can arrive after the decision (e.g., from an agent that was considered as failed). Ignore it.
    if (!know_job(job_description, bid_on_job_message->get_leader()))
      return;

    // Store this remote bid
    all_bids_[job_id].try_emplace(remote_bidder, std::make_pair(remote_bid, remote_tie_breaker));
    WRENCH_DEBUG("Received a bid for Job #%d from %s: %.2f (tie breaker: %f)", job_id,
                 remote_bidder->get_hpc_system_name().c_str(), remote_bid, remote_tie_breaker);

    try_to_decide(job_id);
  }

  // Receive the decision on a job: run it if this agent won, forget about it otherwise
  if (auto decision_message = std::dynamic_pointer_cast<JobDecisionMessage>(event->message)) {
    const auto& job_description = decision_message->get_job_description();
    auto job_id                 = job_description->get_job_id();
    forget_job(job_id);
    if (decision_message->get_winner() == self) {
      decision_message->get_decider()->getCommPort()->dputMessage(new AwardAcknowledgmentMessage(job_id));
      // The same decision can be received twice (e.g., when a successor decides again after the leader failed)
      if (accepted_jobs_.insert(job_id).second)
        accept_job(job_description, decision_message->get_bids(), decision_message->get_num_top_bids());
    }
  }

  // The winner of a job this agent decided on received the decision: the job is not lost
  if (auto ack_message = std::dynamic_pointer_cast<AwardAcknowledgmentMessage>(event->message))
    awarded_jobs_.erase(ack_message->get_job_id());

  // Receive a notification from my heartbeat monitor: another agent stopped (or started again) sending heartbeats
  if (auto heartbeat_failure_message = std::dynamic_pointer_cast<HeartbeatFailureNotificationMessage>(event->message)) {
    const auto& agent = heartbeat_failure_message->get_agent();
    if (heartbeat_failure_message->has_failed()) {
      WRENCH_INFO("'%s' is considered as failed: not waiting for its bids anymore", agent->get_hpc_system_name().c_str());
      scheduling_policy_->mark_agent_as_failed(agent);
      handle_failed_agent(agent);
    } else {
      // It is not added back to the bidders expected for pending jobs, only for the forthcoming ones
      WRENCH_INFO("'%s' is considered as healthy again", agent->get_hpc_system_name().c_str());
      scheduling_policy_->mark_agent_as_healthy(agent);
    }
  }
}

void JobSchedulingAgent::handle_failed_agent(const std::shared_ptr<JobSchedulingAgent>& agent)
{
  auto self = std::static_pointer_cast<JobSchedulingAgent>(shared_from_this());
  // Use sorted job ids, so that decisions are taken in a deterministic order
  auto sorted_job_ids = [](const auto& map, const auto& predicate) {
    std::vector<int> ids;
    for (const auto& [job_id, value] : map)
      if (predicate(job_id, value))
        ids.push_back(job_id);
    std::sort(ids.begin(), ids.end());
    return ids;
  };

  // 1. Jobs whose decider failed: the first healthy agent in the (common) order of the network takes over
  for (auto job_id : sorted_job_ids(job_deciders_, [&agent](int, const auto& decider) { return decider == agent; })) {
    std::shared_ptr<JobSchedulingAgent> successor;
    for (const auto& candidate : scheduling_policy_->get_all_job_scheduling_agents())
      if (candidate != agent && scheduling_policy_->is_healthy(candidate)) {
        successor = candidate;
        break;
      }
    job_deciders_[job_id] = successor;
    if (successor == self) {
      // Decide with the bids at hand, once this agent's own bid is known (if it bids on this job)
      WRENCH_INFO("Job #%d: taking over from '%s' to decide on it", job_id, agent->get_hpc_system_name().c_str());
      expected_bidders_[job_id].clear();
      if (jobs_bid_on_.count(job_id))
        expected_bidders_[job_id].insert(self);
      try_to_decide(job_id);
    }
  }

  // 2. Jobs this agent decides on: do not wait for the bids of the failed agent anymore
  for (auto job_id : sorted_job_ids(expected_bidders_, [&agent](int, const auto& expected) {
         return expected.find(agent) != expected.end();
       })) {
    expected_bidders_[job_id].erase(agent);
    try_to_decide(job_id);
  }

  // 3. Jobs this agent awarded to the failed agent, which did not acknowledge them: they may be lost, award them to
  // another bidder
  for (auto job_id : sorted_job_ids(awarded_jobs_, [&agent](int, const auto& award) { return award.winner == agent; })) {
    auto award = awarded_jobs_.at(job_id);
    awarded_jobs_.erase(job_id);
    award.bids.erase(agent);
    WRENCH_INFO("Job #%d: '%s' did not acknowledge it, awarding it to another bidder", job_id,
                agent->get_hpc_system_name().c_str());
    decide(job_id, award.job_description, award.bids);
  }
}

bool JobSchedulingAgent::know_job(const std::shared_ptr<JobDescription>& job_description,
                                  const std::shared_ptr<JobSchedulingAgent>& leader)
{
  auto job_id = job_description->get_job_id();
  if (decided_jobs_.count(job_id))
    return false;
  if (pending_jobs_.try_emplace(job_id, job_description).second)
    job_deciders_[job_id] = leader;
  return true;
}

void JobSchedulingAgent::forget_job(int job_id)
{
  pending_jobs_.erase(job_id);
  job_deciders_.erase(job_id);
  all_bids_.erase(job_id);
  expected_bidders_.erase(job_id);
  decided_jobs_.insert(job_id);
}

void JobSchedulingAgent::bid_on_job(const std::shared_ptr<JobDescription>& job_description)
{
  auto job_id = job_description->get_job_id();
  // The bid is broadcast when computed (see processEventTimer())
  jobs_bid_on_.insert(job_id);

  // Step 2: Retrieve current state of the HPC_system:
  // 1) number of available node
  // 2) an estimate of the start time for this particular job
  auto current_system_status =
      std::make_shared<HPCSystemStatus>(get_number_of_available_nodes_on(batch_compute_service_),
                                        get_job_start_time_estimate_on(job_description, batch_compute_service_),
                                        get_queue_length(batch_compute_service_));

  // Step 3: Compute a bid for this job description. This bid is based on
  // 1) The job description
  // 2) The HPC system description
  // 3) The current state of the HPC system
  auto [local_bid, decision_time] =
      scheduling_policy_->compute_bid(job_description, hpc_system_description_, current_system_status);
  WRENCH_DEBUG("%s computed a bid in %.2f for Job #%d of %.2f", hpc_system_description_->get_cname(), decision_time,
               job_id, local_bid);

  this->setTimer(S4U_Simulation::getClock() + decision_time,
                 std::string("{\"job_description\":") + job_description->to_json().dump() + ", \"local_bid\": " +
                     std::to_string(local_bid) + ", \"compute_time\": " + std::to_string(decision_time) + "}");
  // Step 4: Broadcast the local bid to the network of agents will be executed when the timer expires. See
  // :processEventTimer() below
}

void JobSchedulingAgent::try_to_decide(int job_id)
{
  // Only the agent deciding on this job (its leader, or a successor) waits for the bids
  auto expected = expected_bidders_.find(job_id);
  if (expected == expected_bidders_.end())
    return;
  const auto& bids = all_bids_[job_id];
  if (bids.empty())
    return;
  for (const auto& bidder : expected->second)
    if (bids.find(bidder) == bids.end())
      return; // More bids need to be received

  // All the bids needed to take a decision in the competitive bidding process have been received
  auto job_description = pending_jobs_.at(job_id);
  auto all_bids        = bids;
  forget_job(job_id);
  decide(job_id, job_description, all_bids);
}

void JobSchedulingAgent::decide(int job_id, const std::shared_ptr<JobDescription>& job_description,
                                const std::map<std::shared_ptr<JobSchedulingAgent>, std::pair<double, double>>& bids)
{
  auto self = std::static_pointer_cast<JobSchedulingAgent>(shared_from_this());
  // Step 5: Determine the winner of the competitive bidding. Only one agent decides on a job (its leader, or a successor
  // if the leader failed), so that all the agents agree even when some of them cannot reach each other.
  auto winner       = scheduling_policy_->determine_bid_winner(bids);
  auto bids_string  = get_all_bids_as_string(bids);
  auto num_top_bids = count_top_bids(bids);
  if (num_top_bids > 1)
    WRENCH_INFO("Job #%d: %zu systems share the highest bid, the tie-breaker placed it on '%s'", job_id, num_top_bids,
                winner->get_hpc_system_name().c_str());
  // Let the other agents know, so that the winner runs the job and the others forget about it
  for (const auto& agent : scheduling_policy_->get_all_job_scheduling_agents())
    if (agent != self)
      agent->getCommPort()->dputMessage(
          new JobDecisionMessage(self, job_description, winner, bids_string, num_top_bids));
  if (winner == self) {
    if (accepted_jobs_.insert(job_id).second)
      accept_job(job_description, bids_string, num_top_bids);
  } else {
    WRENCH_DEBUG("Job #%d: awarded to '%s'", job_id, winner->get_hpc_system_name().c_str());
    awarded_jobs_[job_id] = {winner, job_description, bids};
  }
}

void JobSchedulingAgent::accept_job(const std::shared_ptr<JobDescription>& job_description, const std::string& bids,
                                    size_t num_top_bids)
{
  auto job_id = job_description->get_job_id();
  if (auto failure_code = do_not_pass_acceptance_tests(job_description, hpc_system_description_)) {
    WRENCH_DEBUG("Job #%d did not pass acceptance tests. Notifying the Job Lifecycle Tracker Agent", job_id);
    tracker_->getCommPort()->dputMessage(
        (new JobLifecycleTrackingMessage(job_id, hpc_system_description_->get_name(),
                                         wrench::S4U_Simulation::getClock(), JobLifecycleEventType::REJECT, bids,
                                         get_failure_cause_as_string(failure_code)))
            ->set_num_top_bids(num_top_bids));
  } else {
    WRENCH_DEBUG("Schedule Job #%d (%lu compute nodes for %llu seconds) on '%s'", job_id,
                 job_description->get_num_nodes(), job_description->get_walltime(),
                 hpc_system_description_->get_cname());
    tracker_->getCommPort()->dputMessage((new JobLifecycleTrackingMessage(job_id, hpc_system_description_->get_name(),
                                                                          wrench::S4U_Simulation::getClock(),
                                                                          JobLifecycleEventType::SCHEDULING, bids))
                                             ->set_num_top_bids(num_top_bids));
    build_and_submit_job(job_id, job_description);
  }
}

void JobSchedulingAgent::processEventCompoundJobCompletion(const std::shared_ptr<CompoundJobCompletedEvent>& event)
{
  auto job_id = std::stoi(event->job->getName());
  job_start_info_.erase(job_id);
  WRENCH_DEBUG("Job #%d, which I ran locally, has completed. Notifying the Job Lifecycle Tracker Agent", job_id);
  tracker_->getCommPort()->dputMessage(new JobLifecycleTrackingMessage(job_id, hpc_system_description_->get_name(),
                                                                  wrench::S4U_Simulation::getClock(),
                                                                  JobLifecycleEventType::COMPLETION));
}

void JobSchedulingAgent::build_and_submit_job(int job_id, const std::shared_ptr<JobDescription>& job_description)
{
  auto job = job_manager_->createCompoundJob(std::to_string(job_id));
  auto scaling_factor   = compute_speedup(this->getHost()->get_speed(), hpc_system_description_->has_gpu());
  // The job only uses a fraction of its scaled walltime. The batch scheduler still sees the requested walltime.
  auto runtime_fraction = get_runtime_fraction(job_id, runtime_fraction_lower_bound_);
  auto runtime          = compute_runtime(job_description->get_walltime(), scaling_factor, runtime_fraction);
  // Recorded for every policy, including those that do not estimate runtimes (PureLocal, RandomBidding)
  auto estimated_runtime =
      compute_expected_runtime(job_description->get_walltime(), scaling_factor, runtime_fraction_lower_bound_);
  WRENCH_DEBUG("Job #%d on '%s': walltime = %llu, scaled walltime = %f (scaling_factor = %f), runtime = %f "
               "(runtime_fraction = %f)",
               job_id, hpc_system_description_->get_cname(), job_description->get_walltime(),
               job_description->get_walltime() / scaling_factor, scaling_factor, runtime, runtime_fraction);
  job_start_info_[job_id] = {-1.0, "", runtime_fraction, runtime, estimated_runtime};

  // Tracking action runs first: records the actual start time and the compute nodes allocated by the batch service
  auto tracking = job->addCustomAction(
      "", 0, 0,
      [this, job_id](const std::shared_ptr<ActionExecutor>& executor) {
        auto& info      = job_start_info_.at(job_id);
        info.start_time = wrench::S4U_Simulation::getClock();
        info.node_list  = get_node_list_as_string(executor->getActionExecutionService()->getComputeResources());
      },
      {[](const std::shared_ptr<ActionExecutor>&) {}});
  auto sleeper = job->addSleepAction("", runtime);
  job->addActionDependency(tracking, sleeper);
  // Logging action runs after the sleeper and sends the START event. If the job is killed before (e.g., because some
  // of its compute nodes are shut down), the START event is sent by processEventCompoundJobFailure()
  auto logging = job->addCustomAction(
      "", 0, 0, [this, job_id](const std::shared_ptr<ActionExecutor>&) { send_start_event(job_id); },
      {[](const std::shared_ptr<ActionExecutor>&) {}});
  job->addActionDependency(sleeper, logging);
  std::map<string, string> job_args = {{"-N", std::to_string(job_description->get_num_nodes())},
                                       {"-t", std::to_string(job_description->get_walltime())},
                                       {"-c", "1"}};
  try {
    job_manager_->submitJob(job, batch_compute_service_, job_args);
  } catch (ExecutionException& e) {
    // Happens when compute nodes have been shut down and fewer nodes than requested remain up
    WRENCH_INFO("Job #%d cannot be submitted on '%s': %s", job_id, hpc_system_description_->get_cname(),
                e.getCause()->toString().c_str());
    job_start_info_.erase(job_id);
    tracker_->getCommPort()->dputMessage(new JobLifecycleTrackingMessage(
        job_id, hpc_system_description_->get_name(), wrench::S4U_Simulation::getClock(), JobLifecycleEventType::FAIL,
        "", get_failure_cause_as_string(e.getCause())));
  }
}

void JobSchedulingAgent::send_start_event(int job_id)
{
  const auto& info = job_start_info_.at(job_id);
  tracker_->getCommPort()->dputMessage(new JobLifecycleTrackingMessage(
      job_id, hpc_system_description_->get_name(), info.start_time, JobLifecycleEventType::START, "", "",
      info.node_list, info.runtime_fraction, info.runtime, info.estimated_runtime));
}

void JobSchedulingAgent::processEventCompoundJobFailure(const std::shared_ptr<CompoundJobFailedEvent>& event)
{
  auto job_id = std::stoi(event->job->getName());
  WRENCH_DEBUG("Job #%d, which I'm running locally, has failed. Notifying the Job Lifecycle Tracker Agent", job_id);
  // The job-level cause is a generic SomeActionsHaveFailed: the actual cause (e.g., JobKilled when compute nodes are
  // shut down, NotEnoughResourcesForJob when fewer nodes than requested remain up) is attached to the actions.
  auto cause = event->failure_cause;
  if (std::dynamic_pointer_cast<SomeActionsHaveFailed>(cause)) {
    for (const auto& action : event->job->getActions()) {
      if (action->getFailureCause()) {
        cause = action->getFailureCause();
        break;
      }
    }
  }
  // START is normally reported once the job ends (see build_and_submit_job). If the job was killed while running
  // (e.g., because some of its compute nodes were shut down), report it before the failure.
  if (job_start_info_.at(job_id).start_time >= 0)
    send_start_event(job_id);
  job_start_info_.erase(job_id);
  tracker_->getCommPort()->dputMessage(new JobLifecycleTrackingMessage(
      job_id, hpc_system_description_->get_name(), wrench::S4U_Simulation::getClock(), JobLifecycleEventType::FAIL, "",
      get_failure_cause_as_string(cause)));
}

void JobSchedulingAgent::processEventTimer(const std::shared_ptr<wrench::TimerEvent>& event)
{
  auto mesg = event->toString();
  // Skip "TimerEvent (message: " (21 characters) and remove last ')'
  std::string json_str = mesg.substr(21, mesg.length() - 22);
  // Parse the JSON
  nlohmann::json j = nlohmann::json::parse(json_str);


  constexpr uint64_t SEED = 42;
  auto job_id_val         = static_cast<uint64_t>(j["job_description"]["job_id"].get<int>());
  uint64_t mixed          = SEED ^ (job_id_val * 6364136223846793005ULL)
                                 ^ std::hash<std::string>{}(hpc_system_description_->get_name());
  std::mt19937_64 gen(mixed);
  std::uniform_real_distribution<double> dis(0.0, 100.0);
  auto tie_breaker = dis(gen);

  // Step 4: Broadcast the local bid, unless a decision on this job has already been received
  auto job_id_int = static_cast<int>(job_id_val);
  if (decided_jobs_.count(job_id_int))
    return;
  scheduling_policy_->broadcast_bid_on_job(job_deciders_.at(job_id_int),
                                           std::static_pointer_cast<JobSchedulingAgent>(shared_from_this()),
                                           std::make_shared<JobDescription>(j["job_description"]), j["local_bid"],
                                           tie_breaker);
}

int JobSchedulingAgent::main()
{
  TerminalOutput::setThisProcessLoggingColor(TerminalOutput::COLOR_CYAN);
  WRENCH_INFO("Job Scheduling Agent starting");
  // Create my job manager
  job_manager_ = this->createJobManager();

  // Just waits for events to happen
  while (true) {
    try {
      this->waitForAndProcessNextEvent();
    } catch (ExecutionException& e) {
      // A job description or a bid was lost because an inter-site link is down. The sender will be considered as
      // failed when its heartbeats expire, and this agent will then stop waiting for its bids.
      WRENCH_DEBUG("Lost a message: %s", e.getCause()->toString().c_str());
    }
  }
}

} // namespace wrench
