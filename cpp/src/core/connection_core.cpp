#include "one-xfs-sync/core/connection_core.hpp"
#include "one-xfs-sync/epoll_manager/epoll_manager.h"

#include <utility>

unique_fd::unique_fd(int fd) noexcept : fd_(fd) {}

unique_fd::unique_fd(unique_fd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}

unique_fd& unique_fd::operator=(unique_fd&& other) noexcept
{
    if (this != &other)
    {
        reset(std::exchange(other.fd_, -1));
    }

    return *this;
}

unique_fd::operator bool() const noexcept
{
    return fd_ >= 0;
}

int unique_fd::get() noexcept
{
    return fd_;
}

void unique_fd::reset(int new_fd) noexcept
{
    if (fd_ >= 0) net_loop_close_fd(fd_);
    fd_ = new_fd;
}

int unique_fd::release() noexcept
{
    return std::exchange(fd_, -1);
}

unique_fd::~unique_fd() noexcept
{
    reset();
}

client_session::client_session(int controller_fd, uint64_t id, std::size_t reserve_size) 
    : session_id(id), control_fd(controller_fd), real_threads_count(reserve_size)
{

    connection_pool.reserve(reserve_size);
}

connection_core::connection_core(uint16_t expected_threads) : expected_threads_(expected_threads) {}

std::optional<core_reply> connection_core::on_new_connection(int fd, fd_type type) 
{
    if (fd < 0 || net_framer_.contains(fd) || fd_to_session_.contains(fd))
    {
        return std::nullopt;
    }

    if (type == fd_type::CLIENT_FD)
    {
        net_framer_.try_emplace(fd);
        fd_to_session_.try_emplace(fd, next_session_id_);

        net_codec::net_message msg_answer 
        {
            net_codec::net_message_t::ALLOC_THREADS_REQ,
            next_session_id_++,
            expected_threads_
        };

        return core_reply{fd, msg_answer};
    }
    else if (type == fd_type::WORKER_FD)
    {
        net_framer_.try_emplace(fd);
        workers_.emplace(fd);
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
        std::queue<core_reply> stop_work_answer;

        bool worker {false};
        if (!fd_to_session_.contains(client_fd))
        {
            worker = true;
        }

        if (!worker)
        {
            net_codec::net_message msg_answer 
            {
                net_codec::net_message_t::STOP_WORK,
                fd_to_session_.at(client_fd),
                std::nullopt
            };

            stop_work_answer.emplace(client_fd, msg_answer, true);
        }
        else 
        {
            stop_work_answer.emplace(client_fd, std::nullopt, true);
        }

        clear_client(client_fd);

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

        switch (msg.net_message_t_)
        {
            case net_codec::net_message_t::ALLOC_THREADS_RESP:
            {

                if (    !fd_to_session_.contains(fd) 
                    ||  !msg.thread_count_.has_value() 
                    ||  *msg.thread_count_ < 1 
                    ||  msg.session_id_ != fd_to_session_.at(fd) 
                    ||  sessions_.contains(msg.session_id_))
                {
                    return get_error_answer(fd);
                }

                sessions_.try_emplace(msg.session_id_, std::make_unique<client_session>(fd, msg.session_id_, *(msg.thread_count_)));

                break;
            }
            case net_codec::net_message_t::REGISTER_WORKER:
            {
                if (    !sessions_.contains(msg.session_id_) 
                    ||  !workers_.contains(fd) 
                    ||  sessions_.at(msg.session_id_)->real_threads_count == sessions_.at(msg.session_id_)->connection_pool.size())
                {
                    workers_.erase(fd);
                    return get_error_answer(fd);
                }

                auto& session = sessions_.at(msg.session_id_);

                session->connection_pool.emplace_back(fd);
                workers_.erase(fd);
                net_framer_.erase(fd);

                if (session->real_threads_count == session->connection_pool.size())
                {
                    net_codec::net_message msg_answer
                    {
                        net_codec::net_message_t::OK,
                        msg.session_id_,
                        std::nullopt
                    };
                    answers.emplace(core_reply{session->control_fd, msg_answer, false});
                }

                break;
            }
            case net_codec::net_message_t::STOP_WORK:
            {
                if (!fd_to_session_.contains(fd) || msg.session_id_ != fd_to_session_.at(fd) || !sessions_.contains(fd_to_session_.at(fd)))
                {
                    return get_error_answer(fd);
                }

                net_codec::net_message msg_answer
                {
                    net_codec::net_message_t::OK,
                    msg.session_id_,
                    std::nullopt
                };
                answers.emplace(core_reply{sessions_.at(msg.session_id_)->control_fd, msg_answer, true});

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

std::optional<core_reply> connection_core::on_disconnect(int fd) 
{
    if (fd < 0)
    {
        return std::nullopt;
    }

    if (!fd_to_session_.contains(fd))
    {
        clear_client(fd);
        return std::nullopt;
    }

    uint64_t session {fd_to_session_.at(fd)};
    if (!sessions_.contains(session))
    {
        clear_client(fd);
        return std::nullopt;
    }

    int control_fd {sessions_.at(session)->control_fd};
    clear_client(fd);

    net_codec::net_message msg_answer
    {
        net_codec::net_message_t::OK,
        session,
        std::nullopt
    };

    return core_reply{control_fd, msg_answer, true};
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
                for (int item : pool)
                {
                    net_framer_.erase(item);
                }
                pool.clear();
            }
            sessions_.erase(sess_it);
        }

        fd_to_session_.erase(map_it);
    }

    net_framer_.erase(fd);
    workers_.erase(fd);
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
}