#ifndef CONTROLMESSAGES_H
#define CONTROLMESSAGES_H

#include "agents/HeartbeatMonitorAgent.h"
#include "agents/JobSchedulingAgent.h"
#include "info/JobDescription.h"
#include <wrench-dev.h>

#define CONTROL_MESSAGE_SIZE 0      // Size in bytes
#define BROADCAST_MESSAGE_SIZE 1024 // Size in bytes
// Heartbeats must go through the network to fail when an inter-site link is down (0-byte messages never fail)
#define HEARTBEAT_MESSAGE_SIZE 1024 // Size in bytes

namespace wrench {

/// Message to send a job request to a job scheduling agent
class JobRequestMessage : public ExecutionControllerCustomEventMessage {
  std::shared_ptr<JobSchedulingAgent> leader_;
  std::shared_ptr<JobDescription> job_description_;
  bool can_forward_;
  bool skip_bidding_;
  std::string bids_;
  size_t num_top_bids_;

public:
  /// @brief
  /// @param job_description job description
  /// @param can_forward whether the job can be forwarded to another job scheduling agent
  /// @param skip_bidding whether to skip the bidding process (true when sent by centralized scheduler)
  /// @param bids already computed bids when skip_bidding is true
  /// @param num_top_bids number of systems sharing the highest bid when skip_bidding is true
  JobRequestMessage(const std::shared_ptr<JobDescription>& job_description, bool can_forward, bool skip_bidding = false,
                    const std::string& bids = "", size_t num_top_bids = 0,
                    const std::shared_ptr<JobSchedulingAgent>& leader = nullptr)
      : ExecutionControllerCustomEventMessage(can_forward ? CONTROL_MESSAGE_SIZE : BROADCAST_MESSAGE_SIZE)
      , leader_(leader)
      , job_description_(job_description)
      , can_forward_(can_forward)
      , skip_bidding_(skip_bidding)
      , bids_(bids)
      , num_top_bids_(num_top_bids)
  {
  }
  bool can_be_forwarded() const { return can_forward_; }
  // Agent that received the initial submission of the job, collects the bids, and decides (forwarded requests only)
  const std::shared_ptr<JobSchedulingAgent>& get_leader() const { return leader_; }
  bool should_skip_bidding() const { return skip_bidding_; }
  const std::shared_ptr<JobDescription>& get_job_description() const { return job_description_; }
  const std::string& get_bids() const { return bids_; }
  size_t get_num_top_bids() const { return num_top_bids_; }
};

/// Message to send a bid
class BidOnJobMessage : public ExecutionControllerCustomEventMessage {
  std::shared_ptr<JobSchedulingAgent> leader_;
  const std::shared_ptr<wrench::JobSchedulingAgent> bidder_;
  const std::shared_ptr<JobDescription> job_description_;
  double bid_;
  double tie_breaker_;

public:
  BidOnJobMessage(const std::shared_ptr<wrench::S4U_Daemon>& bidder,
                  const std::shared_ptr<JobDescription>& job_description, double bid, double tie_breaker,
                  const std::shared_ptr<JobSchedulingAgent>& leader = nullptr)
      : ExecutionControllerCustomEventMessage(BROADCAST_MESSAGE_SIZE)
      , leader_(leader)
      , bidder_(std::static_pointer_cast<JobSchedulingAgent>(bidder))
      , job_description_(job_description)
      , bid_(bid)
      , tie_breaker_(tie_breaker)
  {
  }

  const std::shared_ptr<JobSchedulingAgent> get_bidder() const { return bidder_; }
  const std::shared_ptr<JobDescription> get_job_description() const { return job_description_; }
  double get_bid() const { return bid_; }
  double get_tie_breaker() const { return tie_breaker_; }
  // Agent deciding on the job, as known by the bidder (so that agents that hear of the job through a bid know it)
  const std::shared_ptr<JobSchedulingAgent>& get_leader() const { return leader_; }
};

/// Message to send a job lifecycle event notification
enum class JobLifecycleEventType { SUBMISSION, SCHEDULING, REJECT, START, COMPLETION, FAIL };

class JobLifecycleTrackingMessage : public ExecutionControllerCustomEventMessage {
  int job_id_;
  double when_;
  std::string sent_from_;
  JobLifecycleEventType event_type_;
  std::string bids_;
  std::string failure_cause_;
  std::string node_list_;
  double runtime_fraction_;
  double runtime_;
  double estimated_runtime_;
  size_t num_top_bids_ = 0;

public:
  JobLifecycleTrackingMessage(int job_id, const std::string& sender_name, double now, JobLifecycleEventType event_type,
                              const std::string& bids = "", const std::string& failure_cause = "",
                              const std::string& node_list = "", double runtime_fraction = -1, double runtime = -1,
                              double estimated_runtime = -1)
      : ExecutionControllerCustomEventMessage(CONTROL_MESSAGE_SIZE)
      , job_id_(job_id)
      , sent_from_(sender_name)
      , when_(now)
      , event_type_(event_type)
      , bids_(bids)
      , failure_cause_(failure_cause)
      , node_list_(node_list)
      , runtime_fraction_(runtime_fraction)
      , runtime_(runtime)
      , estimated_runtime_(estimated_runtime)
  {
  }
  int get_job_id() const { return job_id_; }
  JobLifecycleEventType get_event_type() const { return event_type_; }
  double get_when() const { return when_; }
  const std::string& get_sender() const { return sent_from_; }
  const std::string& get_bids() const { return bids_; }
  const std::string& get_failure_cause() const { return failure_cause_; }
  const std::string& get_node_list() const { return node_list_; }
  double get_runtime_fraction() const { return runtime_fraction_; }
  double get_runtime() const { return runtime_; }
  double get_estimated_runtime() const { return estimated_runtime_; }
  size_t get_num_top_bids() const { return num_top_bids_; }
  JobLifecycleTrackingMessage* set_num_top_bids(size_t n)
  {
    num_top_bids_ = n;
    return this;
  }
};

/// Sent by the agent deciding on a job (its leader, or a successor if the leader failed) to all the agents: the
/// winner runs the job, the others forget about it
class JobDecisionMessage : public ExecutionControllerCustomEventMessage {
  std::shared_ptr<JobSchedulingAgent> decider_;
  std::shared_ptr<JobDescription> job_description_;
  std::shared_ptr<JobSchedulingAgent> winner_;
  std::string bids_;
  size_t num_top_bids_;

public:
  JobDecisionMessage(const std::shared_ptr<JobSchedulingAgent>& decider,
                     const std::shared_ptr<JobDescription>& job_description,
                     const std::shared_ptr<JobSchedulingAgent>& winner, const std::string& bids, size_t num_top_bids)
      : ExecutionControllerCustomEventMessage(BROADCAST_MESSAGE_SIZE)
      , decider_(decider)
      , job_description_(job_description)
      , winner_(winner)
      , bids_(bids)
      , num_top_bids_(num_top_bids)
  {
  }
  const std::shared_ptr<JobSchedulingAgent>& get_decider() const { return decider_; }
  const std::shared_ptr<JobDescription>& get_job_description() const { return job_description_; }
  const std::shared_ptr<JobSchedulingAgent>& get_winner() const { return winner_; }
  const std::string& get_bids() const { return bids_; }
  size_t get_num_top_bids() const { return num_top_bids_; }
};

/// Sent back by the winner to the decider upon receiving the decision, so that the decider knows the job is not lost
class AwardAcknowledgmentMessage : public ExecutionControllerCustomEventMessage {
  int job_id_;

public:
  explicit AwardAcknowledgmentMessage(int job_id)
      : ExecutionControllerCustomEventMessage(BROADCAST_MESSAGE_SIZE), job_id_(job_id)
  {
  }
  int get_job_id() const { return job_id_; }
};

class HeartbeatMessage : public ExecutionControllerCustomEventMessage {
  std::shared_ptr<HeartbeatMonitorAgent> sender_;

public:
  HeartbeatMessage(const std::shared_ptr<wrench::S4U_Daemon>& sender)
      : ExecutionControllerCustomEventMessage(HEARTBEAT_MESSAGE_SIZE)
      , sender_(std::static_pointer_cast<HeartbeatMonitorAgent>(sender))
  {
  }

  const std::shared_ptr<HeartbeatMonitorAgent>& get_sender() const { return sender_; }
};

/// Sent by a heartbeat monitor to its (co-located) job scheduling agent when another job scheduling agent stops
/// (failed = true) or starts again (failed = false) sending heartbeats
class HeartbeatFailureNotificationMessage : public ExecutionControllerCustomEventMessage {
  std::shared_ptr<JobSchedulingAgent> agent_;
  bool failed_;

public:
  HeartbeatFailureNotificationMessage(const std::shared_ptr<JobSchedulingAgent>& agent, bool failed = true)
      : ExecutionControllerCustomEventMessage(CONTROL_MESSAGE_SIZE), agent_(agent), failed_(failed)
  {
  }

  const std::shared_ptr<JobSchedulingAgent>& get_agent() const { return agent_; }
  bool has_failed() const { return failed_; }
};

} // namespace wrench
#endif // CONTROLMESSAGES_H
