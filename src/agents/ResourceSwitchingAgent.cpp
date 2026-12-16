#include <cmath>
#include <fstream>

#include "agents/JobSchedulingAgent.h"
#include "agents/ResourceSwitchingAgent.h"

WRENCH_LOG_CATEGORY(resource_switching_agent, "Log category for ResourceSwitchingAgent");

namespace wrench {

using json = nlohmann::json;

static const std::string OFF_PREFIX = "off:";
static const std::string ON_PREFIX  = "on:";

void ResourceSwitchingAgent::compute_inter_site_links(const std::string& hostname)
{
  // Routes can only be computed once the platform is sealed, which otherwise only happens when the simulation starts
  simgrid::s4u::Engine::get_instance()->seal_platform();

  // Netzones of the HPC systems: their links (private links, router links, backbone) are not inter-site links
  std::set<const simgrid::s4u::NetZone*> system_zones;
  for (const auto& [name, system] : systems_)
    system_zones.insert(simgrid::s4u::Host::by_name(system.head_node)->get_englobing_zone());

  // Inter-site links: on the routes between the head nodes of the HPC systems (and this agent's host), and outside of
  // the netzone of any HPC system
  std::vector<simgrid::s4u::Host*> endpoints = {simgrid::s4u::Host::by_name(hostname)};
  for (const auto& [name, system] : systems_)
    endpoints.push_back(simgrid::s4u::Host::by_name(system.head_node));
  for (size_t i = 0; i < endpoints.size(); i++)
    for (size_t j = i + 1; j < endpoints.size(); j++) {
      std::vector<simgrid::s4u::Link*> route;
      endpoints[i]->route_to(endpoints[j], route, nullptr);
      for (const auto* link : route)
        if (system_zones.find(link->get_englobing_zone()) == system_zones.end())
          inter_site_links_.insert(link->get_name());
    }
}

void ResourceSwitchingAgent::parse_failure_profile(const std::string& json_file)
{
  std::ifstream file(json_file);
  if (!file.is_open())
    throw std::invalid_argument("ResourceSwitchingAgent: cannot open hardware failure profile '" + json_file + "'");

  json j;
  file >> j;

  for (const auto& entry : j) {
    FailureEvent event;
    auto type = entry.at("type").get<std::string>();
    if (type == "cluster")
      event.type = ResourceType::CLUSTER;
    else if (type == "link")
      event.type = ResourceType::LINK;
    else
      throw std::invalid_argument("ResourceSwitchingAgent: unknown resource type '" + type + "'");

    event.resource = entry.at("resource").get<std::string>();
    event.fraction = entry.value("fraction", 1.0);
    event.off_time = entry.at("off_time").get<double>();
    event.on_time  = entry.value("on_time", -1.0);

    if (event.type == ResourceType::LINK && inter_site_links_.find(event.resource) == inter_site_links_.end())
      throw std::invalid_argument("ResourceSwitchingAgent: '" + event.resource + "' is not an inter-site link");
    // Messages lost while a link is off are only accounted for once heartbeats expire: a shorter outage would go
    // unnoticed, and agents could wait forever for lost bids
    if (event.type == ResourceType::LINK && event.on_time >= 0 &&
        event.on_time - event.off_time <= max_failure_detection_time_)
      throw std::invalid_argument("ResourceSwitchingAgent: '" + event.resource + "' must be off for more than " +
                                  std::to_string(max_failure_detection_time_) +
                                  " seconds (heartbeat period + expiration) for its failure to be detected");
    if (event.type == ResourceType::CLUSTER && systems_.find(event.resource) == systems_.end())
      throw std::invalid_argument("ResourceSwitchingAgent: unknown HPC system '" + event.resource + "'");
    if (event.fraction <= 0 || event.fraction > 1)
      throw std::invalid_argument("ResourceSwitchingAgent: fraction must be in (0, 1] for '" + event.resource + "'");
    if (event.on_time >= 0 && event.on_time <= event.off_time)
      throw std::invalid_argument("ResourceSwitchingAgent: on_time must be after off_time for '" + event.resource +
                                  "'");

    failure_events_.push_back(event);
  }
}

void ResourceSwitchingAgent::schedule_events()
{
  // Timer messages only carry the index of the event in failure_events_
  for (size_t i = 0; i < failure_events_.size(); i++) {
    this->setTimer(failure_events_[i].off_time, OFF_PREFIX + std::to_string(i));
    if (failure_events_[i].on_time >= 0)
      this->setTimer(failure_events_[i].on_time, ON_PREFIX + std::to_string(i));
  }
}

void ResourceSwitchingAgent::turn_off(FailureEvent& event)
{
  if (event.type == ResourceType::LINK) {
    WRENCH_INFO("Turning Link '%s' OFF", event.resource.c_str());
    S4U_Simulation::turnOffLink(event.resource);
    return;
  }

  const auto& system     = systems_.at(event.resource);
  auto& already_off      = nodes_currently_off_[event.resource];
  auto num_nodes         = system.compute_nodes.size();
  auto num_nodes_to_stop = static_cast<size_t>(std::ceil(static_cast<double>(num_nodes) * event.fraction));
  if (num_nodes_to_stop > num_nodes - already_off.size()) {
    WRENCH_WARN("Cannot shut down %zu nodes of '%s': only %zu are up. Shutting them all down", num_nodes_to_stop,
                event.resource.c_str(), num_nodes - already_off.size());
    num_nodes_to_stop = num_nodes - already_off.size();
  }
  if (num_nodes_to_stop == 0)
    return;

  // Deterministically pick the last compute nodes of the system that are still up
  for (auto it = system.compute_nodes.rbegin();
       it != system.compute_nodes.rend() && event.nodes_off.size() < num_nodes_to_stop; ++it)
    if (already_off.find(*it) == already_off.end())
      event.nodes_off.insert(*it);

  WRENCH_INFO("Shutting down %zu/%zu compute nodes (%d%%) of HPC system '%s'", event.nodes_off.size(), num_nodes,
              static_cast<int>(100 * event.fraction), event.resource.c_str());
  // Jobs running on these nodes are killed, and queued jobs that do not fit anymore fail. Their Job Scheduling Agent
  // is notified through a CompoundJobFailedEvent.
  system.batch_compute_service->reclaimHosts(event.nodes_off);
  already_off.insert(event.nodes_off.begin(), event.nodes_off.end());
  system.job_scheduling_agent->set_num_compute_nodes_down(already_off.size());
}

void ResourceSwitchingAgent::turn_on(FailureEvent& event)
{
  if (event.type == ResourceType::LINK) {
    WRENCH_INFO("Turning Link '%s' ON", event.resource.c_str());
    S4U_Simulation::turnOnLink(event.resource);
    return;
  }
  if (event.nodes_off.empty())
    return;

  const auto& system = systems_.at(event.resource);
  WRENCH_INFO("Bringing back %zu compute nodes of HPC system '%s'", event.nodes_off.size(), event.resource.c_str());
  // releaseHosts() requires the exact same set of nodes as the one passed to reclaimHosts()
  system.batch_compute_service->releaseHosts(event.nodes_off);
  for (const auto& node : event.nodes_off)
    nodes_currently_off_[event.resource].erase(node);
  system.job_scheduling_agent->set_num_compute_nodes_down(nodes_currently_off_[event.resource].size());
  event.nodes_off.clear();
}

int ResourceSwitchingAgent::main()
{
  TerminalOutput::setThisProcessLoggingColor(TerminalOutput::COLOR_RED);
  WRENCH_INFO("Resource Switching Agent starting (%zu failure events)", failure_events_.size());
  std::string links;
  for (const auto& link : inter_site_links_)
    links += (links.empty() ? "" : ", ") + link;
  WRENCH_INFO("Inter-site links that can be turned off: %s", links.c_str());
  schedule_events();

  while (true) {
    auto event = this->waitForNextEvent();
    if (auto timer_event = std::dynamic_pointer_cast<TimerEvent>(event)) {
      const std::string& message = timer_event->message;
      if (message.rfind(OFF_PREFIX, 0) == 0)
        turn_off(failure_events_.at(std::stoul(message.substr(OFF_PREFIX.size()))));
      else if (message.rfind(ON_PREFIX, 0) == 0)
        turn_on(failure_events_.at(std::stoul(message.substr(ON_PREFIX.size()))));
    }
  }

  return 0;
}

} // namespace wrench
