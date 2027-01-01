cmake_minimum_required(VERSION 3.10)
project(main_layer)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_subdirectory(c)
add_subdirectory(cpp)

enable_testing()
find_package(Threads REQUIRED)


add_executable(net_loop_tests tests/unit/epoll_manager_tests.cpp)
target_link_libraries(net_loop_tests PRIVATE c_layer Threads::Threads)
target_compile_options(net_loop_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME NetLoopUnitTests COMMAND net_loop_tests)


add_executable(xfs_utils tests/unit/xfs_utils_tests.cpp)
target_link_libraries(xfs_utils PRIVATE c_layer Threads::Threads)
target_compile_options(xfs_utils PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME XfsUtilsTests COMMAND xfs_utils)


add_executable(net_dispatcher_tests tests/unit/net_dispatcher_tests.cpp)
target_link_libraries(net_dispatcher_tests PRIVATE cpp_layer)
target_compile_options(net_dispatcher_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME NetDispatcherUnitTests COMMAND net_dispatcher_tests)


add_executable(net_codec_tests tests/unit/net_codec_tests.cpp)
target_link_libraries(net_codec_tests PRIVATE cpp_layer)
target_compile_options(net_codec_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME NetCodecUnitTests COMMAND net_codec_tests)


add_executable(net_framer_tests tests/unit/net_framer_tests.cpp)
target_link_libraries(net_framer_tests PRIVATE cpp_layer)
target_compile_options(net_framer_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME NetFramerUnitTests COMMAND net_framer_tests)


add_executable(unique_fd_tests tests/unit/unique_fd_tests.cpp)
target_link_libraries(unique_fd_tests PRIVATE cpp_layer)
target_compile_options(unique_fd_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME UniqueFdTests COMMAND unique_fd_tests)


add_executable(thread_pool_tests tests/unit/thread_pool_tests.cpp)
target_link_libraries(thread_pool_tests PRIVATE cpp_layer)
target_compile_options(thread_pool_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME ThreadPoolTests COMMAND thread_pool_tests)


add_executable(connection_core_tests tests/unit/connection_core_tests.cpp)
target_link_libraries(connection_core_tests PRIVATE cpp_layer)
target_compile_options(connection_core_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME ConnectionCoreTests COMMAND connection_core_tests)


add_executable(orchestrator_core_tests tests/unit/orchestrator_core_tests.cpp)
target_link_libraries(orchestrator_core_tests PRIVATE cpp_layer)
target_compile_options(orchestrator_core_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME OrchestratorCoreTests COMMAND orchestrator_core_tests)


add_executable(connection_actor_tests tests/unit/connection_actor_tests.cpp)
target_link_libraries(connection_actor_tests PRIVATE cpp_layer)
target_compile_options(connection_actor_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME ConnectionActorTests COMMAND connection_actor_tests)


add_executable(orchestrator_actor_tests tests/unit/orchestrator_actor_tests.cpp)
target_link_libraries(orchestrator_actor_tests PRIVATE cpp_layer)
target_compile_options(orchestrator_actor_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME OrchestratorActorTests COMMAND orchestrator_actor_tests)


add_executable(client_session_actor_tests tests/unit/client_session_actor_tests.cpp)
target_link_libraries(client_session_actor_tests PRIVATE cpp_layer)
target_compile_options(client_session_actor_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME ClientSessionActorTests COMMAND client_session_actor_tests)


add_executable(connection_actor_with_core_tests tests/integration/connection_actor_with_core_tests.cpp)
target_link_libraries(connection_actor_with_core_tests PRIVATE cpp_layer)
target_compile_options(connection_actor_with_core_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME ConnectionActorWithCoreTests COMMAND connection_actor_with_core_tests)


add_executable(connection_actor_resilience_tests tests/integration/connection_actor_resilience_tests.cpp)
target_link_libraries(connection_actor_resilience_tests PRIVATE cpp_layer)
target_compile_options(connection_actor_resilience_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME ConnectionActorResilienceTests COMMAND connection_actor_resilience_tests)


add_executable(client_session_actor_with_orchestrator_tests tests/integration/client_session_actor_with_orchestrator_tests.cpp)
target_link_libraries(client_session_actor_with_orchestrator_tests PRIVATE cpp_layer)
target_compile_options(client_session_actor_with_orchestrator_tests PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME ClientSessionActorWithOrchestratorTests COMMAND client_session_actor_with_orchestrator_tests)