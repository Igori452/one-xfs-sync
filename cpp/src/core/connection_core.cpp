#include "one-xfs-sync/core/connection_core.hpp"

connection_core::client_session::client_session(std::size_t reserve_size)
{
    connection_pool.reserve(reserve_size);
}

connection_core::connection_core(uint16_t expected_threads) : expected_threads_(expected_threads) {}

std::optional<core_reply> connection_core::on_new_connection(int client_fd) 
{
    if (client_fd < 0 || net_framer_.contains(client_fd) || fd_to_session_.contains(client_fd))
    {
        return std::nullopt;
    }

    net_framer_.try_emplace(client_fd);
    fd_to_session_.try_emplace(client_fd, next_session_id_);

    sessions_.try_emplace(next_session_id_, std::make_unique<client_session>(expected_threads_));

    net_codec::net_message msg_answer 
    {
        net_codec::net_message_t::ALLOC_THREADS_REQ,
        next_session_id_++,
        expected_threads_
    };

    return core_reply{client_fd, msg_answer};
}

std::queue<core_reply> connection_core::on_data_received(int fd, std::span<const uint8_t> data) 
{
    if (fd < 0 || data.empty() || !net_framer_.contains(fd) || !fd_to_session_.contains(fd))
    {
        return {};
    }

    auto get_error_answer = [this](int client_fd) -> std::queue<core_reply>
    {
        
        net_codec::net_message msg_answer 
        {
            net_codec::net_message_t::STOP_WORK,
            fd_to_session_[client_fd],
            std::nullopt
        };
        clear_client(client_fd);

        std::queue<core_reply> stop_work_answer;
        stop_work_answer.emplace(client_fd, msg_answer, true);

        return stop_work_answer;
    };

    auto& framer {net_framer_[fd]};
    std::queue<net_codec::net_message> msgs{};

    if (framer.feed(data))
    {
        while(framer.has_message())
        {
            msgs.emplace(*(framer.pop()));
        }
    }
    else 
    {
        return get_error_answer(fd);
    }

    std::queue<core_reply> answers;

    while(!msgs.empty())
    {
        auto& msg {msgs.front()};

        switch (msg.net_message_t_)
        {
            case net_codec::net_message_t::ALLOC_THREADS_RESP:
                // ...
                break;
            case net_codec::net_message_t::STOP_WORK:
                // ...
                break;
            case net_codec::net_message_t::REGISTER_WORKER:
                // ...
                break;
            default:
                return get_error_answer(fd);
        }

        msgs.pop();
    }

    return answers;
}

core_reply connection_core::on_disconnect(int fd) {}

void clear_client(int client_fd) {}

bool connection_core::client_is_ready(int client_fd) const noexcept {}

std::optional<std::vector<int>> connection_core::take_ready_connections(int client_fd) {}