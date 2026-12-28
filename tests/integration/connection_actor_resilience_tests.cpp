#include "one-xfs-sync/actors/connection_actor.hpp"
#include "one-xfs-sync/actors/orchestrator_actor.hpp"

#include <arpa/inet.h>
#include <cassert>
#include <fcntl.h>
#include <future>
#include <iostream>

namespace
{

using namespace std::chrono_literals;

class faulty_connection_core
{
private:
    connection_core real_core_;
    std::vector<int> tracked_fds_;

public:
    static inline std::atomic<int> crash_mode{0}; // 0 - норма, 1 - runtime_error, 2 - throw int, 3 - hang
    static inline std::atomic<int> cleanup_calls{0};
    static inline std::atomic<bool> stop_hang{false};

    explicit faulty_connection_core(uint16_t expected_threads)
        : real_core_(expected_threads) {}

    std::optional<core_reply> on_new_connection(unique_fd fd, fd_type type)
    {
        if (fd.get() >= 0)
        {
            tracked_fds_.push_back(fd.get());
        }
        return real_core_.on_new_connection(std::move(fd), type);
    }

    std::queue<core_reply> on_data_received(int fd, std::span<const uint8_t> data)
    {
        int mode = crash_mode.exchange(0);
        if (mode == 1)
        {
            throw std::runtime_error("injected fatal runtime_error in connection_core");
        }
        if (mode == 2)
        {
            throw 42;
        }
        if (mode == 3)
        {
            while (!stop_hang.load(std::memory_order_acquire))
            {
                std::this_thread::sleep_for(5ms);
            }
            return {};
        }
        return real_core_.on_data_received(fd, data);
    }

    void on_disconnect(int fd) { real_core_.on_disconnect(fd); }
    bool client_is_ready(int fd) const { return real_core_.client_is_ready(fd); }
    std::optional<client_session> take_ready_connection(int fd) { return real_core_.take_ready_connection(fd); }

    void clear_all_clients() noexcept
    {
        real_core_.clear_all_clients();

        for (int fd : tracked_fds_)
        {
            assert(::fcntl(fd, F_GETFD) == -1 && errno == EBADF);
        }
        tracked_fds_.clear();

        ++cleanup_calls;
    }
};

int connect_and_send_byte(uint16_t port)
{
    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(sock >= 0);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = ::htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    assert(::connect(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
    uint8_t byte = 0xAA;
    assert(::send(sock, &byte, 1, 0) == 1);
    return sock;
}

void test_cleanup_closes_ports_and_sleeps_without_restart()
{
    faulty_connection_core::crash_mode = 0;
    faulty_connection_core::cleanup_calls = 0;

    auto dummy_orch = std::make_shared<orchestrator_actor<>>(500ms, [](std::string_view) {});
    auto conn = std::make_shared<connection_actor<faulty_connection_core>>(listen_ports{0, 0}, dummy_orch, 2);
    conn->start();

    faulty_connection_core::crash_mode = 1;
    uint16_t port = conn->active_ports().client_port;
    int s = connect_and_send_byte(port);

    for (int i = 0; i < 50 && faulty_connection_core::cleanup_calls == 0; ++i)
    {
        std::this_thread::sleep_for(5ms);
    }
    assert(faulty_connection_core::cleanup_calls == 1);

    int probe = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(probe >= 0);
    sockaddr_in probe_addr{};
    probe_addr.sin_family = AF_INET;
    probe_addr.sin_port = ::htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &probe_addr.sin_addr);
    assert(::connect(probe, reinterpret_cast<sockaddr*>(&probe_addr), sizeof(probe_addr)) < 0);
    assert(faulty_connection_core::cleanup_calls == 1);

    conn->stop();
    ::close(probe);
    ::close(s);
    std::cout << "[PASS] test_cleanup_closes_ports_and_sleeps_without_restart\n";
}

void test_crash_and_recovery_with_orchestrator()
{
    faulty_connection_core::crash_mode = 0;
    faulty_connection_core::cleanup_calls = 0;

    std::atomic<bool> fatal_called{false};
    auto fatal_cb = [&](std::string_view err) {
        std::cerr << "FATAL: " << std::string(err) << '\n';
        fatal_called = true;
    };

    auto orch = std::make_shared<orchestrator_actor<>>(40ms, fatal_cb);
    auto conn = std::make_shared<connection_actor<faulty_connection_core>>(listen_ports{0, 0}, orch, 2);
    orch->add_peer(conn, actor_role::CONNECTION_ACTOR);

    conn->start();
    orch->start();

    std::this_thread::sleep_for(90ms);
    assert(!fatal_called);

    faulty_connection_core::crash_mode = 1;
    uint16_t port1 = conn->active_ports().client_port;
    int s1 = connect_and_send_byte(port1);

    for (int i = 0; i < 50 && faulty_connection_core::cleanup_calls == 0; ++i)
    {
        std::this_thread::sleep_for(5ms);
    }
    assert(faulty_connection_core::cleanup_calls == 1);
    assert(!fatal_called);

    std::this_thread::sleep_for(90ms);

    faulty_connection_core::crash_mode = 2;
    int prev_cleanups = faulty_connection_core::cleanup_calls.load();
    uint16_t port2 = conn->active_ports().client_port;
    int s2 = connect_and_send_byte(port2);

    for (int i = 0; i < 50 && faulty_connection_core::cleanup_calls == prev_cleanups; ++i)
    {
        std::this_thread::sleep_for(5ms);
    }
    assert(faulty_connection_core::cleanup_calls > prev_cleanups);
    assert(!fatal_called);

    std::this_thread::sleep_for(90ms);
    uint16_t port3 = conn->active_ports().client_port;

    int s3 = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(s3 >= 0);

    timeval tv{2, 0};
    ::setsockopt(s3, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = ::htons(port3);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    assert(::connect(s3, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);

    net_framer framer;
    uint8_t buf[256];
    std::optional<net_codec::net_message> recv_msg;

    while (!recv_msg.has_value())
    {
        ssize_t r = ::recv(s3, buf, sizeof(buf), 0);
        assert(r > 0);
        assert(framer.feed(std::span<const uint8_t>(buf, static_cast<std::size_t>(r))));
        recv_msg = framer.pop();
    }

    assert(recv_msg->type == net_codec::net_message_t::ALLOC_THREADS_REQ);
    auto* msg_threads {std::get_if<uint16_t>(&(recv_msg->payload))};
    assert(msg_threads);
    assert(*msg_threads == 2);
    assert(!fatal_called);

    orch->stop();
    conn->stop();
    ::close(s1);
    ::close(s2);
    ::close(s3);
    std::cout << "[PASS] test_crash_and_recovery_with_orchestrator\n";
}

void test_unrecoverable_crash_triggers_fatal_callback()
{
    std::promise<std::string> fatal_promise;
    auto fatal_fut = fatal_promise.get_future();
    auto fatal_cb = [&](std::string_view err) {
        try { fatal_promise.set_value(std::string(err)); } catch (...) {}
    };

    class broken_on_restart_actor : public connection_actor<> {
    public:
        using connection_actor<>::connection_actor;
    protected:
        void on_init() override {
            throw std::runtime_error("cannot bind port on restart");
        }
    };

    auto orch = std::make_shared<orchestrator_actor<>>(20ms, fatal_cb);
    auto conn = std::make_shared<broken_on_restart_actor>(listen_ports{0, 0}, orch, 2);
    orch->add_peer(conn, actor_role::CONNECTION_ACTOR);

    conn->start();
    orch->start();

    orch->send(message{sys_actor_failed{conn, "initial crash"}});
    assert(fatal_fut.wait_for(500ms) == std::future_status::ready);

    orch->stop();
    conn->stop();
    std::cout << "[PASS] test_unrecoverable_crash_triggers_fatal_callback\n";
}

void test_infinite_loop_hang_triggers_fatal_callback()
{
    faulty_connection_core::crash_mode = 0;
    faulty_connection_core::cleanup_calls = 0;
    faulty_connection_core::stop_hang.store(false, std::memory_order_release);

    std::promise<std::string> fatal_promise;
    auto fatal_fut = fatal_promise.get_future();
    auto fatal_cb = [&](std::string_view err) {
        try { fatal_promise.set_value(std::string(err)); } catch (...) {}
    };

    auto orch = std::make_shared<orchestrator_actor<>>(20ms, fatal_cb);
    auto conn = std::make_shared<connection_actor<faulty_connection_core>>(listen_ports{0, 0}, orch, 2);
    orch->add_peer(conn, actor_role::CONNECTION_ACTOR);

    conn->start();
    orch->start();

    faulty_connection_core::crash_mode = 3;
    uint16_t port = conn->active_ports().client_port;
    int s = connect_and_send_byte(port);

    assert(fatal_fut.wait_for(500ms) == std::future_status::ready);

    faulty_connection_core::stop_hang.store(true, std::memory_order_release);

    orch->stop();
    conn->stop();
    ::close(s);
    std::cout << "[PASS] test_infinite_loop_hang_triggers_fatal_callback\n";
}

} // namespace

int main()
{
    test_cleanup_closes_ports_and_sleeps_without_restart();
    test_crash_and_recovery_with_orchestrator();
    test_unrecoverable_crash_triggers_fatal_callback();
    test_infinite_loop_hang_triggers_fatal_callback();
    std::cout << "All resilience tests passed without abort!\n";
    return 0;
}
