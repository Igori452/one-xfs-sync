#include "one-xfs-sync/actors/connection_actor.hpp"
#include "one-xfs-sync/actor/message.hpp"

#include <iostream>
#include <cassert>
#include <sys/socket.h>
#include <arpa/inet.h>

namespace 
{

struct sim_socket 
{
    unique_fd fd;
    net_framer framer;

    explicit sim_socket(uint16_t port)
    {
        int sock {::socket(AF_INET, SOCK_STREAM, 0)};
        assert(sock >= 0);

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = ::htons(port);
        ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

        assert(::connect(sock, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) == 0);
        fd.reset(sock);
    }

    void send_msg(net_codec::net_message_t type, uint64_t s_id, std::optional<uint16_t> msg = std::nullopt)
    {
        auto send_msg {net_codec::encode(net_codec::net_message{type, s_id, msg})};
        assert(send_msg.has_value());
        ssize_t sent {::send(fd.get(), send_msg->data(), send_msg->size(), 0)};
        assert(sent == static_cast<ssize_t>(send_msg->size()));
    }

    net_codec::net_message recv_msg() 
    {
        uint8_t buf[1024];
        while (true)
        {
            auto framer_msg {framer.pop()};
            if (framer_msg.has_value())
            {
                return *framer_msg;
            }

            ssize_t r {::recv(fd.get(), buf, sizeof(buf), 0)};
            assert(r > 0);
            framer.feed(std::span<const uint8_t>(buf, static_cast<std::size_t>(r)));
        }
    }
};

class orchestrator_spy : public actor 
{
    private:
        std::mutex mutex_;
        std::condition_variable cv_;

        std::queue<client_session> sessions_;

        void on_receive(message& msg) override;     
    public:
        std::optional<client_session> orchestrator_spy::pop_session(
            std::chrono::milliseconds timeout = std::chrono::milliseconds(1000));
};

void orchestrator_spy::on_receive(message& msg)
{
    std::visit(overloaded{
        [this](msg_connection_actor_session_ready& msg) {
            std::lock_guard lock(mutex_);
            sessions_.emplace(std::move(msg.session));
            cv_.notify_all();
        },
        [](const auto&) {}
    }, msg);
}

std::optional<client_session> orchestrator_spy::pop_session(std::chrono::milliseconds timeout)
{
    std::unique_lock lock(mutex_);
    if (!cv_.wait_for(lock, timeout, [this](){ return !sessions_.empty(); }))
    {
        return std::nullopt;
    }

    client_session session {std::move(sessions_.front())};
    sessions_.pop();
    return session;
}

}

void default_test() 
{
    auto orch {std::make_shared<orchestrator_spy>()};
    auto conn {connection_actor(listen_ports{0, 0}, orch, 8)};
}


main () 
{

    default_test();

    std::cout << "\nAll integrations tests passed successfully!\n";
    return 0;
}