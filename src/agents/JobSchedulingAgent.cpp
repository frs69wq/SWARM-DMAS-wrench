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
  // Receive a Job Request message. It can be an initial submission or a forward.
  if (auto job_request_message = std::dynamic_pointer_cast<JobRequestMessage>(event->message)) {
    const auto& job_description = job_request_message->get_job_description();
    auto job_id                 = job_description->get_job_id();
    WRENCH_DEBUG("Received a job request message for Job #%d: %lu compute nodes for %llu seconds", job_id,
                 job_description->get_num_nodes(), job_description->get_walltime());

    if (job_request_message->should_skip_bidding()) {
      // This job was sent by a centralized submission agent - decision already made, submit directly
      WRENCH_DEBUG("Job #%d assigned by centralized scheduler - submitting directly to local batch system", job_id);

      if (auto failure_code = do_not_pass_acceptance_tests(job_description, hpc_system_description_)) {
        WRENCH_DEBUG("Job #%d did not pass acceptance tests. Notifying the Job Lifecycle Tracker Agent", job_id);
        tracker_->getCommPort()->dputMessage((new JobLifecycleTrackingMessage(
            job_id, hpc_system_description_->get_name(), wrench::S4U_Simulation::getClock(),
            JobLifecycleEventType::REJECT, job_request_message->get_bids(), get_failure_cause_as_string(failure_code)))
            ->set_num_top_bids(job_request_message->get_num_top_bids()));
      } else {
        WRENCH_DEBUG("Schedule Job #%d (%lu compute nodes for %llu seconds) on '%s'", job_id,
                     job_description->get_num_nodes(), job_description->get_walltime(),
                     hpc_system_description_->get_cname());
        tracker_->getCommPort()->dputMessage((new JobLifecycleTrackingMessage(job_id, hpc_system_description_->get_name(),
                                                                        wrench::S4U_Simulation::getClock(),
                                                                        JobLifecycleEventType::SCHEDULING,
                                                                        job_request_message->get_bids()))
                                         ->set_num_top_bids(job_request_message->get_num_top_bids()));

        build_and_submit_job(job_id, job_description);
      }
    } else {
      // Decentralized bidding mode
      // Check if this job request is an initial submission from the Workload Submission Agent that can be
      // forwarded (depending on the SchedulingPolicy) to other Job Scheduling Agents.
      if (job_request_message->can_be_forwarded()) {
        // This is an initial submission
        // Step 1: Broadcast the JobDescription to the network of Job Scheduling Agents
        scheduling_policy_->broadcast_job_description(this->getName(), job_description);
      }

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
  }

  // Receive a bid for a job
  if (auto bid_on_job_message = std::dynamic_pointer_cast<BidOnJobMessage>(event->message)) {
    auto job_description    = bid_on_job_message->get_job_description();
    auto job_id             = job_description->get_job_id();
    auto remote_bidder      = bid_on_job_message->get_bidder();
    auto remote_bid         = bid_on_job_message->get_bid();
    auto remote_tie_breaker = bid_on_job_message->get_tie_breaker();

    // Increase the number of received bids fot this job
    scheduling_policy_->received_bid_for(this->getName(), job_id);
    WRENCH_DEBUG("Received a bid (%lu/%lu) for Job #%d from %s: %.2f (tie breaker: %f)",
                 scheduling_policy_->get_num_received_bids(this->getName(), job_id),
                 scheduling_policy_->get_num_needed_bids(), job_id, remote_bidder->get_hpc_system_name().c_str(),
                 remote_bid, remote_tie_breaker);

    // Store this remote bid
    all_bids_[job_id].try_emplace(remote_bidder, std::make_pair(remote_bid, remote_tie_breaker));

    if (scheduling_policy_->get_num_received_bids(this->getName(), job_id) ==
        scheduling_policy_->get_num_needed_bids()) {
      // All the bids needed to take a decision in the competitive bidding process have been received
      // Step 5: Determine if this agent won the competitive bidding.
      if (this->getName() == scheduling_policy_->determine_bid_winner(all_bids_[job_id])->getName()) {
        auto num_top_bids = count_top_bids(all_bids_[job_id]);
        if (num_top_bids > 1)
          WRENCH_INFO("Job #%d: %zu systems share the highest bid, the tie-breaker placed it on '%s'", job_id,
                      num_top_bids, hpc_system_description_->get_cname());
        if (auto failure_code = do_not_pass_acceptance_tests(job_description, hpc_system_description_)) {
          WRENCH_DEBUG("Job #%d did not pass acceptance and has failed. Notifying the Job Lifecycle Tracker Agent",
                       job_id);
          tracker_->getCommPort()->dputMessage((new JobLifecycleTrackingMessage(
              job_id, hpc_system_description_->get_name(), wrench::S4U_Simulation::getClock(),
              JobLifecycleEventType::REJECT, get_all_bids_as_string(all_bids_[job_id]),
              get_failure_cause_as_string(failure_code)))
              ->set_num_top_bids(num_top_bids));
        } else {
          WRENCH_DEBUG("Schedule Job #%d (%lu compute nodes for %llu seconds) on '%s'", job_id,
                       job_description->get_num_nodes(), job_description->get_walltime(),
                       hpc_system_description_->get_cname());
          tracker_->getCommPort()->dputMessage((new JobLifecycleTrackingMessage(
              job_id, hpc_system_description_->get_name(), wrench::S4U_Simulation::getClock(),
              JobLifecycleEventType::SCHEDULING, get_all_bids_as_string(all_bids_[job_id])))
              ->set_num_top_bids(num_top_bids));

          build_and_submit_job(job_id, job_description);
        }
      } // if this agent did not win, just proceed.
      // Bids are not needed anymore for this job: a scheduling decision has been taken by one of the agents, and the
      // values of the bids have been sent to the job lifecycle tracker.
      all_bids_.erase(job_id);
    } // More bids need to be received
  }

  // Receive a heartbeat failure notification
  if (auto heartbeat_failure_message = std::dynamic_pointer_cast<HeartbeatFailureNotificationMessage>(event->message)) {
    auto failed_agent = heartbeat_failure_message->get_failed_agent();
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

  // Step 4: Broadcast the local bid to the network of agents

  constexpr uint64_t SEED = 42;
  auto job_id_val         = static_cast<uint64_t>(j["job_description"]["job_id"].get<int>());
  uint64_t mixed          = SEED ^ (job_id_val * 6364136223846793005ULL)
                                 ^ std::hash<std::string>{}(hpc_system_description_->get_name());
  std::mt19937_64 gen(mixed);
  std::uniform_real_distribution<double> dis(0.0, 100.0);
  auto tie_breaker = dis(gen);

  scheduling_policy_->broadcast_bid_on_job(shared_from_this(), std::make_shared<JobDescription>(j["job_description"]),
                                           j["local_bid"], tie_breaker);
}

int JobSchedulingAgent::main()
{
  TerminalOutput::setThisProcessLoggingColor(TerminalOutput::COLOR_CYAN);
  WRENCH_INFO("Job Scheduling Agent starting");
  simgrid::s4u::this_actor::on_exit([this](bool /*failed*/) {
    WRENCH_DEBUG("I have been killed! kill my HeartbeatMonitorAgent too!");
    heartbeat_monitor_->killActor();
  });

  // Create my job manager
  job_manager_ = this->createJobManager();

  // Just waits for events to happen
  while (true)
    this->waitForAndProcessNextEvent();
}

} // namespace wrench
