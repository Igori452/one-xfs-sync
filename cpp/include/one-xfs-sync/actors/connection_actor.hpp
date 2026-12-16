#pragma once

#include "one-xfs-sync/core/connection_core.hpp"
#include "one-xfs-sync/actor/actor.hpp"

#include "one-xfs-sync/epoll_manager/epoll_manager.h"
#include "one-xfs-sync/utils/net_dispatcher.hpp"

#include <concepts>
#include <utility>
#include <cerrno>
#include <stdexcept>

template<typename T>
concept connection_core_case = requires(T core, int fd, fd_type type, std::span<const uint8_t> data) 
{
    { core.on_new_connection(fd, type) }        -> std::same_as<std::optional<core_reply>>;
    { core.on_data_received(fd, data) }         -> std::same_as<std::queue<core_reply>>;
    { core.on_disconnect(fd) }                  -> std::same_as<std::optional<core_reply>>;
    { std::as_const(core).client_is_ready(fd) } -> std::same_as<bool>;
    { core.take_ready_connection(fd) }          -> std::same_as<std::optional<client_session>>;     
};

template <connection_core_case Core = connection_core>
class connection_actor : public actor
{
    private:

        static constexpr std::size_t NET_EVENTS_SIZE {64};
        using net_loop_ptr = std::unique_ptr<net_loop_t, decltype(&net_loop_destroy)>;

        net_loop_ptr net_loop_ {nullptr, &net_loop_destroy};
        net_dispatcher net_dispatcher_;
        Core connection_core_;

        int listen_client_fd_ {-1};
        int listen_worker_fd_ {-1};

        void run_loop() override;
        void handle_net_event(net_event_t event);
        bool is_running();
        std::optional<message> try_pop_message();

    protected:
        void on_receive(const message& msg) override;
        void on_notify() override;
        void on_stop() override;

    public:
        connection_actor() = delete;
        template<typename... Args>
        connection_actor(int listen_client_fd, int listen_worker_fd, Args&&... args);

        ~connection_actor() override;
};

template<connection_core_case Core>
template<typename... Args>
connection_actor<Core>::connection_actor(int listen_client_fd, int listen_worker_fd, Args&&... args) 
    :  net_loop_(net_loop_create(), &net_loop_destroy),
        net_dispatcher_(net_loop_.get()),
        connection_core_(std::forward<Args>(args)...),
        listen_client_fd_(listen_client_fd), 
        listen_worker_fd_(listen_worker_fd)
{
    if (!net_loop_)
    {
        throw std::runtime_error("Failed to create net_loop_t");
    }

    if (listen_client_fd_ >= 0 && !net_loop_add_fd(net_loop_.get(), listen_client_fd_)) 
    {
        throw std::runtime_error("Failed to register listen_client_fd");
    }

    if (listen_worker_fd_ >= 0 && !net_loop_add_fd(net_loop_.get(), listen_worker_fd_))
    {
        throw std::runtime_error("Failed to register listen_worker_fd");
    }
}

template<connection_core_case Core>
void connection_actor<Core>::run_loop()
{
    net_event_t events[NET_EVENTS_SIZE];
    while(true)
    {   
        int evs = net_loop_wait(net_loop_.get(), events, NET_EVENTS_SIZE, -1);

        if (!is_running()) break;
        
        while(auto msg = try_pop_message())
        {
            if (!is_running()) break;
            on_receive(*msg);
        }

        for (int i {0}; i < evs; ++i)
        {
            if (!is_running()) break;
            handle_net_event(events[i]);
        }
    }
}

template<connection_core_case Core>
void connection_actor<Core>::handle_net_event(net_event_t event)
{
    switch (event.event_type)
    {
        case NET_EVENT_WAKEUP:
        {
            break;
        }
        case NET_EVENT_READ:
        {
            break;
        }
        case NET_EVENT_WRITE:
        {
            break;
        }
        case NET_EVENT_DISCONNECT:
        {
            break;
        }
        case NET_EVENT_ERROR:
        {
            break;
        }
        default:
            break;
    }
}

template<connection_core_case Core>
void connection_actor<Core>::on_receive(const message& msg)
{

}

template<connection_core_case Core>
void connection_actor<Core>::on_notify() 
{
    if (net_loop_)
    {
        net_loop_wakeup(net_loop_.get());
    }
}

template<connection_core_case Core>
void connection_actor<Core>::on_stop() 
{
    on_notify();
}

template<connection_core_case Core>
bool connection_actor<Core>::is_running()
{
    std::unique_lock lock(mutex_);
    return running_;
}

template<connection_core_case Core>
std::optional<message> connection_actor<Core>::try_pop_message()
{
    std::unique_lock lock(mutex_);
    if (mailbox_.empty())
    {
        return std::nullopt;
    }

    message msg {mailbox_.front()};
    mailbox_.pop();

    return msg;
}

template<connection_core_case Core>
connection_actor<Core>::~connection_actor()
{
    stop();
}