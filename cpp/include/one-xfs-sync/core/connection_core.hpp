#pragma once

#include "one-xfs-sync/actor/message.hpp"
#include "one-xfs-sync/utils/net_framer.hpp"

#include <map>
#include <memory>

struct core_reply 
{
    int target_fd {-1};
    std::optional<net_codec::net_message> msg;
    bool close_fd {false};
};

class connection_core
{
    private:
        struct client_session
        {
            int control_fd {-1};
            std::vector<int> connection_pool;

            client_session() = delete;
            explicit client_session(std::size_t reserve_size);
        };

        uint16_t expected_threads_ {0};

        std::map<int, net_framer> net_framer_;
        std::map<int, uint64_t> fd_to_session_;

        std::map<uint64_t, std::unique_ptr<client_session>> sessions_;
        uint64_t next_session_id_ {1};

    public:
        connection_core() = delete;
        explicit connection_core(uint16_t expected_threads);
        
        connection_core(const connection_core&) = delete;
        connection_core& operator=(const connection_core&) = delete;

        std::optional<core_reply> on_new_connection(int client_fd);
        std::queue<core_reply> on_data_received(int fd, std::span<const uint8_t> data);
        core_reply on_disconnect(int fd);

        void clear_client(int client_fd);

        bool client_is_ready(int client_fd) const noexcept;
        std::optional<std::vector<int>> take_ready_connections(int client_fd);
};