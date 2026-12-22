#pragma once

#include <wrench.h>
#include <memory>
#include <string>

namespace swarm_extension {
// Load the platform through WRENCH's regular entry point, including its platform sanity checks.
inline void load_platform(const std::shared_ptr<wrench::Simulation>& simulation, const std::string& library) {
  simulation->instantiatePlatform(library);
}
}
