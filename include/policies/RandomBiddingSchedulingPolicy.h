#ifndef RANDOM_BIDDING_SCHEDULING_POLICY_H
#define RANDOM_BIDDING_SCHEDULING_POLICY_H

#include <algorithm>
#include <cmath>

#include "agents/JobSchedulingAgent.h"
#include "messages/ControlMessages.h"
#include "policies/SchedulingPolicy.h"

class RandomBiddingSchedulingPolicy : public SchedulingPolicy {

public:
  void broadcast_job_description(const std::shared_ptr<wrench::JobSchedulingAgent>& leader,
                                 const std::shared_ptr<JobDescription>& job_description) override
  {
    for (const auto& other_agent : get_job_scheduling_agent_network())
      if (other_agent != leader)
        other_agent->getCommPort()->dputMessage(new wrench::JobRequestMessage(job_description, false, false, "", 0, leader));
  }

  std::pair<double, double> compute_bid(const std::shared_ptr<JobDescription>& /*job_description*/,
                                        const std::shared_ptr<HPCSystemDescription>& /*hpc_system_description*/,
                                        const std::shared_ptr<HPCSystemStatus>& /*hpc_system_status*/) override
  {

    std::random_device rd;  // Seed
    std::mt19937 gen(rd()); // Mersenne Twister engine
    std::uniform_real_distribution<double> dis(0.0, std::nextafter(1.0, 2.0));

    // Bids are rounded to 3 decimals, as in the Python bidders
    return std::make_pair(std::round(dis(gen) * 1000) / 1000, 0.0);
  }


  std::shared_ptr<wrench::JobSchedulingAgent> determine_bid_winner(
      const std::map<std::shared_ptr<wrench::JobSchedulingAgent>, std::pair<double, double>>& all_bids) const override
  {
    if (all_bids.empty())
      return nullptr;

    auto max_it = std::max_element(all_bids.begin(), all_bids.end(), [](const auto& a, const auto& b) {
      // All bids contains a pair of double: the bid (first) and a tie_breaker (second)
      if (a.second.first != b.second.first)
        return a.second.first < b.second.first; // higher value wins
      else if (a.second.second != b.second.second)
        return a.second.second < b.second.second; // tie-breaker: higher value wins
      else
        return a.first < b.first; // safety tie-breaker: lower pointer address wins
    });

    return max_it->first;
  }
};
#endif // RANDOM_BIDDING_SCHEDULING_POLICY_H
