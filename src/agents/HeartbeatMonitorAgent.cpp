#include "agents/HeartbeatMonitorAgent.h"
#include "messages/ControlMessages.h"

WRENCH_LOG_CATEGORY(heartbeat_monitor_agent, "Log category for HeartbeatMonitorAgent");

namespace wrench {

void HeartbeatMonitorAgent::send_heartbeats()
{
  for (const auto& agent : heartbeat_monitor_agent_network_) {
    agent->getCommPort()->dputMessage(new HeartbeatMessage(shared_from_this()));
    WRENCH_DEBUG("Sent heartbeat to %s", agent->getName().c_str());
  }
}

void HeartbeatMonitorAgent::check_expired_heartbeats()
{
  double now = S4U_Simulation::getClock();
  for (const auto& [agent, last_time] : last_heartbeat_time_) {
    // Notify the job scheduling agent only once per failure
    if (now - last_time > expiration_ && expired_.insert(agent).second) {
      WRENCH_WARN("Agent %s failed to send heartbeat (last at %.2f)", agent->getName().c_str(), last_time);
      job_scheduling_agent_->getCommPort()->dputMessage(
          new HeartbeatFailureNotificationMessage(agent->get_job_scheduling_agent()));
    }
  }
}

int HeartbeatMonitorAgent::main()
{
  TerminalOutput::setThisProcessLoggingColor(TerminalOutput::COLOR_YELLOW);
  WRENCH_INFO("Heartbeat Monitor Agent starting");

  this->setTimer(period_, "heartbeat_timer");

  while (true) {
    std::shared_ptr<ExecutionEvent> event;
    try {
      event = this->waitForNextEvent();
    } catch (ExecutionException& e) {
      // A heartbeat was lost because an inter-site link is down. This is detected when the heartbeat expires.
      WRENCH_DEBUG("Lost a message: %s", e.getCause()->toString().c_str());
      continue;
    }

    if (auto timer_event = std::dynamic_pointer_cast<TimerEvent>(event)) {
      // Killing this monitor from the on_exit callback of the job scheduling agent does not work (a dying actor
      // cannot issue simcalls), so the monitor checks whether its job scheduling agent is still alive and stops
      // sending heartbeats otherwise. The other monitors will then detect the failure.
      if (job_scheduling_agent_->getState() == S4U_Daemon::State::DOWN) {
        WRENCH_INFO("My job scheduling agent is dead, stopping");
        return 0;
      }
      this->send_heartbeats();
      this->check_expired_heartbeats();
      this->setTimer(S4U_Simulation::getClock() + period_, "heartbeat_timer");
    }

    if (auto hb_event = std::dynamic_pointer_cast<CustomEvent>(event)) {
      if (auto hb_msg = std::dynamic_pointer_cast<HeartbeatMessage>(hb_event->message)) {
        const auto& sender           = hb_msg->get_sender();
        last_heartbeat_time_[sender] = S4U_Simulation::getClock();
        WRENCH_DEBUG("Received heartbeat from %s", sender->getName().c_str());
        if (expired_.erase(sender)) {
          WRENCH_WARN("Agent %s sends heartbeats again", sender->getName().c_str());
          job_scheduling_agent_->getCommPort()->dputMessage(
              new HeartbeatFailureNotificationMessage(sender->get_job_scheduling_agent(), false));
        }
      }
    }
  }

  return 0;
}

} // namespace wrench
