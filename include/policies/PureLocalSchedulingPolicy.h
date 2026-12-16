#ifndef PURE_LOCAL_SCHEDULING_POLICY_H
#define PURE_LOCAL_SCHEDULING_POLICY_H

#include "messages/ControlMessages.h"
#include "policies/SchedulingPolicy.h"

class PureLocalSchedulingPolicy : public SchedulingPolicy {

public:
  void broadcast_job_description(const std::shared_ptr<wrench::JobSchedulingAgent>& /* leader */,
                                 const std::shared_ptr<JobDescription>& /* job_description */) override
  {
    // Nothing to broadcast: the job stays where it has been submitted
  }

  std::vector<std::shared_ptr<wrench::JobSchedulingAgent>>
  get_expected_bidders(const std::shared_ptr<wrench::JobSchedulingAgent>& self) override
  {
    return {self}; // only bids for itself
  }

  void broadcast_bid_on_job(const std::shared_ptr<wrench::JobSchedulingAgent>& leader,
                            const std::shared_ptr<wrench::JobSchedulingAgent>& bidder,
                            const std::shared_ptr<JobDescription>& job_description, double bid,
                            double tie_breaker) override
  {
    // Just sends a BidOnJobMessage to itself
    bidder->getCommPort()->dputMessage(new wrench::BidOnJobMessage(bidder, job_description, bid, tie_breaker, leader));
  }

  std::pair<double, double> compute_bid(const std::shared_ptr<JobDescription>& /*job_description*/,
                                        const std::shared_ptr<HPCSystemDescription>& /*hpc_system_description*/,
                                        const std::shared_ptr<HPCSystemStatus>& /*hpc_system_status*/) override
  {
    return std::make_pair(1.0, 0.0);
  }


  std::shared_ptr<wrench::JobSchedulingAgent> determine_bid_winner(
      const std::map<std::shared_ptr<wrench::JobSchedulingAgent>, std::pair<double, double>>& all_bids) const override
  {
    return all_bids.begin()->first;
  }
};
#endif // PURE_LOCAL_SCHEDULING_POLICY_H
