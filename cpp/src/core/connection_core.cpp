#include "one-xfs-sync/core/connection_core.hpp"
#include "one-xfs-sync/epoll_manager/epoll_manager.h"

client_session::client_session(unique_fd controller_fd, uint64_t id, std::size_t reserve_size) 
    : session_id(id), control_fd(std::move(controller_fd)), real_threads_count(reserve_size)
{

    connection_pool.reserve(reserve_size);
}

connection_core::connection_core(uint16_t expected_threads) : expected_threads_(expected_threads) {}

std::optional<core_reply> connection_core::on_new_connection(unique_fd fd, fd_type type) 
{
    if (fd.get() < 0 || net_framer_.contains(fd.get()) || fd_to_session_.contains(fd.get()))
    {
        return std::nullopt;
    }

    int val_fd {fd.get()};
    if (type == fd_type::CLIENT_FD)
    {
        net_framer_.try_emplace(val_fd);
        fd_to_session_.try_emplace(val_fd, next_session_id_);
        clients_.try_emplace(val_fd, std::move(fd));

        auto msg_answer = net_codec::make_threads_msg(
            net_codec::net_message_t::ALLOC_THREADS_REQ,
            next_session_id_++,
            expected_threads_
        );
        if (!msg_answer.has_value())
        {
            clear_client(val_fd);
            return std::nullopt;
        }

        return core_reply{val_fd, std::move(*msg_answer)};
    }
    else if (type == fd_type::WORKER_FD)
    {
        net_framer_.try_emplace(val_fd);
        workers_.try_emplace(val_fd, std::move(fd));
    }
    
    return std::nullopt;
}

std::queue<core_reply> connection_core::on_data_received(int fd, std::span<const uint8_t> data) 
{
    if (fd < 0 || data.empty() || !net_framer_.contains(fd))
    {
        return {};
    }

    auto get_error_answer = [this](int client_fd) -> std::queue<core_reply>
    {
        clear_client(client_fd);
        return {};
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
        if (workers_.contains(fd))
        {
            workers_.erase(fd);
            return get_error_answer(fd);
        }
        return get_error_answer(fd);
    }

    std::queue<core_reply> answers;

    while(!msgs.empty())
    {
        auto& msg {msgs.front()};

        switch (msg.type)
        {
            case net_codec::net_message_t::ALLOC_THREADS_RESP:
            {
                const auto* threads_count = std::get_if<uint16_t>(&msg.payload);
                if (    !fd_to_session_.contains(fd) 
                    ||  !threads_count
                    ||  *threads_count < 1 
                    ||  msg.session_id != fd_to_session_.at(fd) 
                    ||  sessions_.contains(msg.session_id)
                    ||  !clients_.contains(fd))
                {
                    return get_error_answer(fd);
                }

                auto client_it {clients_.find(fd)};
                sessions_.try_emplace(
                    msg.session_id, 
                    std::make_unique<client_session>(std::move(client_it->second), msg.session_id, *threads_count)
                );
                clients_.erase(client_it);

                break;
            }
            case net_codec::net_message_t::REGISTER_WORKER:
            {
                if (    !sessions_.contains(msg.session_id) 
                    ||  !workers_.contains(fd) 
                    ||  sessions_.at(msg.session_id)->real_threads_count == sessions_.at(msg.session_id)->connection_pool.size())
                {
                    workers_.erase(fd);
                    return get_error_answer(fd);
                }

                auto& session {sessions_.at(msg.session_id)};

                auto worker_it {workers_.find(fd)};
                session->connection_pool.emplace_back(std::move(worker_it->second));
                workers_.erase(worker_it);
                net_framer_.erase(fd);

                if (session->real_threads_count == session->connection_pool.size())
                {
                    auto msg_answer = net_codec::make_empty_msg(net_codec::net_message_t::OK, msg.session_id);
                    if (!msg_answer.has_value())
                    {
                        return get_error_answer(fd);
                    }
                    answers.emplace(core_reply{session->control_fd.get(), std::move(*msg_answer)});
                }

                break;
            }
            case net_codec::net_message_t::STOP_WORK:
            {
                if (!fd_to_session_.contains(fd) || msg.session_id != fd_to_session_.at(fd) || !sessions_.contains(fd_to_session_.at(fd)))
                {
                    return get_error_answer(fd);
                }

                clear_client(fd);

                break;
            }
            default:
                return get_error_answer(fd);
        }

        msgs.pop();
    }

    return answers;
}

void connection_core::on_disconnect(int fd) 
{
    clear_client(fd);
}

void connection_core::clear_client(int fd) noexcept
{
    if (fd < 0)
    {
        return;
    }

    if (auto map_it = fd_to_session_.find(fd); map_it != fd_to_session_.end())
    {
        if (auto sess_it = sessions_.find(map_it->second); sess_it != sessions_.end())
        {
            if (sess_it->second)
            {
                auto& pool = sess_it->second->connection_pool;
                for (auto& item : pool)
                {
                    net_framer_.erase(item.get());
                }
                pool.clear();
            }
            sessions_.erase(sess_it);
        }

        fd_to_session_.erase(map_it);
    }

    net_framer_.erase(fd);
    workers_.erase(fd);
    clients_.erase(fd);
}

bool connection_core::client_is_ready(int fd) const
{
    if (fd < 0 || !fd_to_session_.contains(fd) || !sessions_.contains(fd_to_session_.at(fd)))
    {
        return false;
    }

    return sessions_.at(fd_to_session_.at(fd))->real_threads_count == sessions_.at(fd_to_session_.at(fd))->connection_pool.size() 
            && sessions_.at(fd_to_session_.at(fd))->real_threads_count != 0;
}

std::optional<client_session> connection_core::take_ready_connection(int fd) 
{
    if (!client_is_ready(fd))
    {
        return std::nullopt;
    }

    client_session session {std::move(*(sessions_.at(fd_to_session_.at(fd))))};
    clear_client(fd);

    return session;
}

void connection_core::clear_all_clients() noexcept
{
    sessions_.clear();
    workers_.clear();
    fd_to_session_.clear();
    net_framer_.clear();
    clients_.clear();
}