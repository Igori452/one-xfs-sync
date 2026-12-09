#include "one-xfs-sync/core/connection_core.hpp"

connection_core::connection_core(std::size_t expected_threads) {}

core_reply connection_core::on_new_connection(int client_fd) {}

std::vector<core_reply> connection_core::on_data_received(int fd, std::span<const uint8_t> data) {}

core_reply connection_core::on_disconnect(int fd) {}

bool connection_core::client_is_ready(int client_fd) const noexcept {}

std::optional<std::vector<int>> connection_core::take_ready_connections(int client_fd) {}