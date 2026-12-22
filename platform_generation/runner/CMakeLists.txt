cmake_minimum_required(VERSION 3.16)
project(swarm_extension_runner LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/../../conf/cmake")
include(CTest)

# Build the same repository-local loader that the Inspector checks use.
add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/../loader" loader)
find_package(SimGrid 4.1 REQUIRED)
find_package(FSMod REQUIRED)
find_package(WRENCH REQUIRED)
find_package(nlohmann_json REQUIRED)

add_executable(swarm_extension swarm_extension.cpp)
target_include_directories(swarm_extension PRIVATE
  ${WRENCH_INCLUDE_DIR} ${SimGrid_INCLUDE_DIR} ${FSMOD_INCLUDE_DIR})
target_link_libraries(swarm_extension PRIVATE
  WRENCH::WRENCH SimGrid::SimGrid FSMOD::FSMOD nlohmann_json::nlohmann_json ${CMAKE_DL_LIBS})
target_compile_definitions(swarm_extension PRIVATE
  SWARM_DEFAULT_LOADER="$<TARGET_FILE:swarm_platform>")
add_dependencies(swarm_extension swarm_platform)

if(BUILD_TESTING)
  find_package(Python3 COMPONENTS Interpreter REQUIRED)
  foreach(fixture IN ITEMS two_facilities multihop_facilities full)
    if(fixture STREQUAL "full")
      set(platform "${CMAKE_CURRENT_SOURCE_DIR}/../generated/fabric_platform.json")
    else()
      set(platform "${CMAKE_CURRENT_SOURCE_DIR}/../generated/${fixture}/fabric_platform.json")
    endif()
    set(load_test runner_${fixture}_loads_platform)
    add_test(NAME ${load_test}
      COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_loading.py
        --runner $<TARGET_FILE:swarm_extension> --loader $<TARGET_FILE:swarm_platform>
        --probe $<TARGET_FILE:platform_probe> --platform ${platform}
        --report-dir ${CMAKE_CURRENT_BINARY_DIR}/checks/${fixture})
    set_tests_properties(${load_test} PROPERTIES TIMEOUT 30)
  endforeach()
  add_test(NAME runner_invalid_inputs
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_loading.py
      --runner $<TARGET_FILE:swarm_extension> --loader $<TARGET_FILE:swarm_platform>
      --platform ${CMAKE_CURRENT_SOURCE_DIR}/../generated/two_facilities/fabric_platform.json
      --report-dir ${CMAKE_CURRENT_BINARY_DIR}/checks/invalid-inputs --invalid-inputs)
  set_tests_properties(runner_invalid_inputs PROPERTIES TIMEOUT 30)
  add_test(NAME runner_minimal_wrench_loading_smoke
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_loading.py
      --runner $<TARGET_FILE:swarm_extension> --loader $<TARGET_FILE:swarm_platform>
      --platform ${CMAKE_CURRENT_SOURCE_DIR}/../generated/two_facilities/fabric_platform.json
      --report-dir ${CMAKE_CURRENT_BINARY_DIR}/checks/minimal-smoke --compatible-smoke)
  set_tests_properties(runner_minimal_wrench_loading_smoke PROPERTIES TIMEOUT 30)
  add_test(NAME runner_memory_metadata COMMAND ${Python3_EXECUTABLE}
    ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_memory.py --runner $<TARGET_FILE:swarm_extension>
    --report-dir ${CMAKE_CURRENT_BINARY_DIR}/checks/memory-metadata)
  set_tests_properties(runner_memory_metadata PROPERTIES TIMEOUT 60)
endif()
