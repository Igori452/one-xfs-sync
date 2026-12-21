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
    { core.clear_all_clients() } noexcept       -> std::same_as<void>;   
};

struct listen_fds 
{
    int client_fd;
    int worker_fd;
};

struct listen_ports 
{
    uint16_t client_port;
    uint16_t worker_port;
};

template <connection_core_case Core = connection_core>
class connection_actor : public supervised_actor
{
    private:

        static constexpr std::size_t NET_EVENTS_SIZE {64};
        using net_loop_ptr = std::unique_ptr<net_loop_t, decltype(&net_loop_destroy)>;

        net_loop_ptr net_loop_ {nullptr, &net_loop_destroy};
        net_dispatcher net_dispatcher_;
        Core connection_core_;

        int listen_client_fd_ {-1};
        int listen_worker_fd_ {-1};
        listen_ports ports_cfg_;

        void run_loop() override;
        void handle_net_event(net_event_t event);
        void init() const;

    protected:
        void on_receive(const message& msg) override;
        void on_notify() override;
        void on_stop() override;

        void on_cleanup() noexcept override;
        void on_init() override;

    public:
        connection_actor() = delete;
        template<typename... Args>
        explicit connection_actor(listen_fds fds, actor_ref_t orchestrator, Args&&... args);

        template<typename... Args>
        explicit connection_actor(listen_ports ports, actor_ref_t orchestrator, Args&&... args);

        const Core& core() const noexcept;

        ~connection_actor() override;
};

template<connection_core_case Core>
template<typename... Args>
connection_actor<Core>::connection_actor(listen_fds fds, actor_ref_t orchestrator, Args&&... args) 
    :   supervised_actor(std::move(orchestrator)),
        net_loop_(net_loop_create(), &net_loop_destroy),
        net_dispatcher_(net_loop_.get()),
        connection_core_(std::forward<Args>(args)...),
        listen_client_fd_(fds.client_fd), 
        listen_worker_fd_(fds.worker_fd)
{
    if (!net_loop_add_fd(listen_client_fd_)) 
    {
        close(listen_client_fd_);
        listen_client_fd_ = -1;
    }

    if (!net_loop_add_fd(listen_worker_fd_)) 
    {
        close(listen_worker_fd_);
        listen_worker_fd_ = -1;
    }
    init();
    ports_cfg_ = listen_ports{get_local_port(listen_client_fd_), get_local_port(listen_worker_fd_)};
}

template<connection_core_case Core>
template<typename... Args>
connection_actor<Core>::connection_actor(listen_ports ports, actor_ref_t orchestrator, Args&&... args)
    :   supervised_actor(std::move(orchestrator)),
        net_loop_(net_loop_create(), &net_loop_destroy),
        net_dispatcher_(net_loop_.get()),
        connection_core_(std::forward<Args>(args)...),
        listen_client_fd_(net_loop_create_listen_socket(net_loop_.get(), ports.client_port)), 
        listen_worker_fd_(net_loop_create_listen_socket(net_loop_.get(), ports.worker_port)),
        ports_cfg_(std::move(ports))
{
    try {
        init();
    }
    catch(...)
    {
        on_cleanup();
        throw;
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
    auto clear_fd {[this](int fd) {
        net_dispatcher_.clear_queue(fd);
        connection_core_.on_disconnect(fd);
        net_loop_close_fd(net_loop_.get(), fd);
    }};

    switch (event.event_type)
    {
        case NET_EVENT_WAKEUP:
        {
            break;
        }
        case NET_EVENT_READ:
        {
            if (event.fd == listen_client_fd_)
            {
                while (true)
                {
                    int client_fd = net_loop_accept(net_loop_.get(), listen_client_fd_);
                    if (client_fd < 0) break;

                    if (auto rep = connection_core_.on_new_connection(client_fd, fd_type::CLIENT_FD); rep && rep->msg)
                    {
                        if (auto encoded = net_codec::encode(*rep->msg))
                        {
                            net_dispatcher_.send(rep->target_fd, *encoded, rep->close_fd);
                        }
                    }
                }
            }
            else if (event.fd == listen_worker_fd_)
            {
                while(true)
                {
                    int worker_fd {net_loop_accept(net_loop_.get(), listen_worker_fd_)};
                    if (worker_fd < 0) break;

                    connection_core_.on_new_connection(worker_fd, fd_type::WORKER_FD);
                }
            }
            else 
            {
                uint8_t buf[1024];

                while (true)
                {
                    ssize_t recv_bytes {net_loop_try_recv(event.fd, buf, sizeof(buf))};
                    if (recv_bytes < 0)
                    {
                        clear_fd(event.fd);
                        break;
                    }
                    if (recv_bytes == 0) break;

                    std::span<const uint8_t> data {buf, static_cast<std::size_t>(recv_bytes)};
                    auto answers_queue {connection_core_.on_data_received(event.fd, data)};

                    while(!answers_queue.empty())
                    {
                        core_reply& reply {answers_queue.front()};

                        if (reply.target_fd >= 0)
                        {
                            if (reply.msg.has_value())
                            {
                                if (auto encoded = net_codec::encode(*reply.msg))
                                {
                                    net_dispatcher_.send(reply.target_fd, *encoded, reply.close_fd);
                                }
                            }
                            else if (reply.close_fd)
                            {   
                                net_dispatcher_.clear_queue(reply.target_fd);
                                net_loop_close_fd(net_loop_.get(), reply.target_fd);
                            }

                            if (connection_core_.client_is_ready(reply.target_fd))
                            {
                                if (auto session {connection_core_.take_ready_connection(reply.target_fd)})
                                {
                                    net_loop_remove_fd(net_loop_.get(), session->control_fd);
                                    for(int worker : session->connection_pool)
                                    {
                                        net_loop_remove_fd(net_loop_.get(), worker);
                                    }
                                    
                                    //orchestrator_->send(message{std::move(*session)});
                                }
                            }
                        }

                        answers_queue.pop();
                    }
                }
            }

            break;
        }
        case NET_EVENT_WRITE:
        {
            if (!net_dispatcher_.on_writable(event.fd))
            {
                clear_fd(event.fd);
            }
            break;
        }
        case NET_EVENT_DISCONNECT:
        case NET_EVENT_ERROR:
        {
            clear_fd(event.fd);
            break;
        }
        default:
            break;
    }
}

template<connection_core_case Core>
void connection_actor<Core>::init() const
{
    if (!orchestrator_)
    {
        throw std::invalid_argument("Orchestrator actor reference cannot be null");
    }

    if (!net_loop_)
    {
        throw std::runtime_error("Failed to create net_loop_t");
    }

    if (listen_client_fd_ < 0) 
    {
        throw std::runtime_error("Failed to register listen_client_fd");
    }

    if (listen_worker_fd_ < 0)
    {
        throw std::runtime_error("Failed to register listen_worker_fd");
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
void connection_actor<Core>::on_cleanup() noexcept
{
    net_dispatcher_.clear_all_queue();
    connection_core_.clear_all_clients();

    if (listen_client_fd_ >= 0) ::close(listen_client_fd_);
    listen_client_fd_ = -1;

    if (listen_worker_fd_ >= 0) ::close(listen_worker_fd_);
    listen_worker_fd_ = -1;

    net_dispatcher_ = net_dispatcher{nullptr};
    net_loop_.reset();
}

template<connection_core_case Core>
void connection_actor<Core>::on_init()
{
    net_loop_.reset(net_loop_create());
    net_dispatcher_ = net_dispatcher(net_loop_.get());
    listen_client_fd_ = net_loop_create_listen_socket(net_loop_.get(), ports_cfg_.client_port);
    listen_worker_fd_ = net_loop_create_listen_socket(net_loop_.get(), ports_cfg_.worker_port);

    init();
}

template<connection_core_case Core>
const Core& connection_actor<Core>::core() const noexcept { return connection_core_; }

template<connection_core_case Core>
connection_actor<Core>::~connection_actor()
{
    stop();
}