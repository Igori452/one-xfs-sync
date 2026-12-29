#include "one-xfs-sync/actors/client_session_actor.hpp"
#include "one-xfs-sync/actors/orchestrator_actor.hpp"
#include "one-xfs-sync/utils/net_codec.hpp"
#include "one-xfs-sync/utils/net_framer.hpp"

#include <sys/socket.h>
#include <cassert>
#include <iostream>

namespace
{

using namespace std::chrono_literals;

class dummy_connection_actor : public supervised_actor
{
    protected:
        void on_receive(message&) override {}
        void on_cleanup() noexcept override {}
        void on_init() override {}

    public:
        using supervised_actor::supervised_actor;
        ~dummy_connection_actor() override { stop(); }
};

class mock_scanner_actor : public supervised_actor
{
    private:
        mutable std::mutex mtx_;
        std::condition_variable cv_;
        std::queue<message> inbox_;

    protected:
        void on_receive(message& msg) override
        {
            {
                std::lock_guard lock(mtx_);
                inbox_.push(std::move(msg));
            }
            cv_.notify_all();
        }

        void on_cleanup() noexcept override {}
        void on_init() override {}

    public:
        using supervised_actor::supervised_actor;

        template <typename MsgT>
        std::optional<MsgT> wait_for(std::chrono::milliseconds timeout = 500ms)
        {
            std::unique_lock lock(mtx_);
            const auto deadline = std::chrono::steady_clock::now() + timeout;

            while (true)
            {
                while (!inbox_.empty())
                {
                    message m = std::move(inbox_.front());
                    inbox_.pop();
                    if (auto* target = std::get_if<MsgT>(&m))
                    {
                        return std::move(*target);
                    }
                }

                if (cv_.wait_until(lock, deadline) == std::cv_status::timeout)
                {
                    return std::nullopt;
                }
            }
        }

        ~mock_scanner_actor() override { stop(); }
};

// Хелпер: создаёт пару сокетов и упаковывает серверный конец в client_session
std::pair<client_session, unique_fd> make_test_session(uint64_t session_id)
{
    int sv[2]{-1, -1};
    assert(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv) == 0);

    client_session session{unique_fd(sv[0]), session_id, 0};

    return {std::move(session), unique_fd(sv[1])};
}

// Хелпер: вычитывает одно сообщение протокола из клиентского сокета
std::optional<net_codec::net_message> recv_net_msg(int client_fd, net_framer& framer, std::chrono::milliseconds timeout = 500ms)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    uint8_t buf[256];

    while (std::chrono::steady_clock::now() < deadline)
    {
        if (auto msg = framer.pop())
        {
            return msg;
        }

        ssize_t n = ::recv(client_fd, buf, sizeof(buf), 0);
        if (n > 0)
        {
            assert(framer.feed(std::span<const uint8_t>(buf, static_cast<std::size_t>(n))));
            if (auto msg = framer.pop())
            {
                return msg;
            }
        }
        else if (n == 0)
        {
            return std::nullopt;
        }
        else
        {
            assert(errno == EAGAIN || errno == EWOULDBLOCK);
            std::this_thread::sleep_for(5ms);
        }
    }
    return std::nullopt;
}

// Полный цикл: session_ready -> PATH_REQ от клиента -> маршрутизация в сканер -> ответ клиенту (успех и ошибка)
void test_full_request_response_routing()
{
    std::atomic<bool> fatal_called{false};
    auto orch = std::make_shared<orchestrator_actor<>>(100ms, [&](std::string_view) { fatal_called = true; });
    auto conn_mock = std::make_shared<dummy_connection_actor>(orch);
    auto scanner_mock = std::make_shared<mock_scanner_actor>(orch);
    auto session_actor = std::make_shared<client_session_actor>(orch);

    orch->add_peer(conn_mock, actor_role::CONNECTION_ACTOR);
    orch->add_peer(scanner_mock, actor_role::SCANNER_ACTOR);
    orch->add_peer(session_actor, actor_role::CLIENT_SESSION_ACTOR);

    conn_mock->start();
    scanner_mock->start();
    session_actor->start();
    orch->start();

    const uint64_t session_id = 101;
    auto [session, client_fd] = make_test_session(session_id);

    // Имитируем завершение рукопожатия от connection_actor
    orch->send(message{msg_connection_actor_session_ready{std::move(session)}});
    std::this_thread::sleep_for(15ms);

    // Клиент отправляет PATH_REQ -> оркестратор должен переслать его в scanner_mock
    const std::string target_path = "/mnt/xfs/volume1/dataset";
    auto req = net_codec::make_path_req(session_id, target_path);
    assert(req.has_value());
    auto encoded_req = net_codec::encode(*req);
    assert(encoded_req.has_value());
    assert(::send(client_fd.get(), encoded_req->data(), encoded_req->size(), 0) == static_cast<ssize_t>(encoded_req->size()));

    auto forwarded_req = scanner_mock->wait_for<msg_path_req>();
    assert(forwarded_req.has_value());
    assert(forwarded_req->session == session_id);
    assert(forwarded_req->path == target_path);

    // Сканер отвечает успехом -> оркестратор пересылает в client_session_actor -> клиент получает PATH_RESP_SUCCESS
    net_framer client_framer;
    orch->send(message{msg_path_resp{session_id, target_path, true}});

    auto resp_ok = recv_net_msg(client_fd.get(), client_framer);
    assert(resp_ok.has_value());
    assert(resp_ok->type == net_codec::net_message_t::PATH_RESP_SUCCESS);
    assert(resp_ok->session_id == session_id);

    // Сканер отвечает ошибкой -> клиент получает PATH_RESP_ERROR
    orch->send(message{msg_path_resp{session_id, "/bad/path", false}});

    auto resp_err = recv_net_msg(client_fd.get(), client_framer);
    assert(resp_err.has_value());
    assert(resp_err->type == net_codec::net_message_t::PATH_RESP_ERROR);
    assert(resp_err->session_id == session_id);

    assert(!fatal_called.load());

    orch->stop();
    session_actor->stop();
    scanner_mock->stop();
    conn_mock->stop();
    std::cout << "[PASS] test_full_request_response_routing\n";
}

// Несколько одновременных клиентов — ответы не путаются между сессиями
void test_multiple_concurrent_sessions_isolation()
{
    std::atomic<bool> fatal_called{false};
    auto orch = std::make_shared<orchestrator_actor<>>(100ms, [&](std::string_view) { fatal_called = true; });
    auto scanner_mock = std::make_shared<mock_scanner_actor>(orch);
    auto session_actor = std::make_shared<client_session_actor>(orch);

    orch->add_peer(scanner_mock, actor_role::SCANNER_ACTOR);
    orch->add_peer(session_actor, actor_role::CLIENT_SESSION_ACTOR);

    scanner_mock->start();
    session_actor->start();
    orch->start();

    auto [s1, c1_fd] = make_test_session(1);
    auto [s2, c2_fd] = make_test_session(2);

    orch->send(message{msg_connection_actor_session_ready{std::move(s1)}});
    orch->send(message{msg_connection_actor_session_ready{std::move(s2)}});
    std::this_thread::sleep_for(15ms);

    // Отправляем ответ для 2-й сессии (ошибка) и 1-й сессии (успех)
    orch->send(message{msg_path_resp{2, "/p2", false}});
    orch->send(message{msg_path_resp{1, "/p1", true}});

    net_framer f1, f2;
    auto r1 = recv_net_msg(c1_fd.get(), f1);
    auto r2 = recv_net_msg(c2_fd.get(), f2);

    assert(r1.has_value() && r1->type == net_codec::net_message_t::PATH_RESP_SUCCESS && r1->session_id == 1);
    assert(r2.has_value() && r2->type == net_codec::net_message_t::PATH_RESP_ERROR && r2->session_id == 2);
    assert(!fatal_called.load());

    orch->stop();
    session_actor->stop();
    scanner_mock->stop();
    std::cout << "[PASS] test_multiple_concurrent_sessions_isolation\n";
}

// Разрыв сессии по инициативе оркестратора (msg_client_disconnected) -> клиент получает STOP_WORK и EOF
void test_orchestrator_disconnects_client_gracefully()
{
    std::atomic<bool> fatal_called{false};
    auto orch = std::make_shared<orchestrator_actor<>>(100ms, [&](std::string_view) { fatal_called = true; });
    auto session_actor = std::make_shared<client_session_actor>(orch);

    orch->add_peer(session_actor, actor_role::CLIENT_SESSION_ACTOR);
    session_actor->start();
    orch->start();

    const uint64_t session_id = 303;
    auto [session, client_fd] = make_test_session(session_id);
    orch->send(message{msg_connection_actor_session_ready{std::move(session)}});
    std::this_thread::sleep_for(15ms);

    // Оркестратор инициирует отключение клиента через client_session_actor
    session_actor->remove_client(session_id);

    net_framer client_framer;
    auto stop_msg = recv_net_msg(client_fd.get(), client_framer);
    assert(stop_msg.has_value());
    assert(stop_msg->type == net_codec::net_message_t::STOP_WORK);
    assert(stop_msg->session_id == session_id);

    // Убеждаемся, что сокет закрыт на стороне сервера
    uint8_t byte = 0;
    ssize_t res = -1;
    for (int i = 0; i < 50; ++i)
    {
        res = ::recv(client_fd.get(), &byte, 1, 0);
        if (res == 0) break;
        std::this_thread::sleep_for(5ms);
    }
    assert(res == 0);
    assert(!fatal_called.load());

    orch->stop();
    session_actor->stop();
    std::cout << "[PASS] test_orchestrator_disconnects_client_gracefully\n";
}

// Клиент сам отключается (STOP_WORK или обрыв) -> оркестратор не падает и продолжает штатно пинговать акторы
void test_client_disconnect_keeps_orchestrator_healthy()
{
    std::atomic<bool> fatal_called{false};
    auto orch = std::make_shared<orchestrator_actor<>>(40ms, [&](std::string_view) { fatal_called = true; });
    auto session_actor = std::make_shared<client_session_actor>(orch);

    orch->add_peer(session_actor, actor_role::CLIENT_SESSION_ACTOR);
    session_actor->start();
    orch->start();

    const uint64_t session_id = 404;
    auto [session, client_fd] = make_test_session(session_id);
    orch->send(message{msg_connection_actor_session_ready{std::move(session)}});
    std::this_thread::sleep_for(15ms);

    // Клиент присылает STOP_WORK и закрывает сокет
    auto stop_msg = net_codec::make_empty_msg(net_codec::net_message_t::STOP_WORK, session_id);
    assert(stop_msg.has_value());
    auto encoded = net_codec::encode(*stop_msg);
    assert(encoded.has_value());
    assert(::send(client_fd.get(), encoded->data(), encoded->size(), 0) == static_cast<ssize_t>(encoded->size()));
    client_fd.reset();

    // Ждём несколько тиков пинга оркестратора, проверяя устойчивость связки
    std::this_thread::sleep_for(120ms);
    assert(!fatal_called.load());

    orch->stop();
    session_actor->stop();
    std::cout << "[PASS] test_client_disconnect_keeps_orchestrator_healthy\n";
}

} // namespace

int main()
{
    test_full_request_response_routing();
    test_multiple_concurrent_sessions_isolation();
    test_orchestrator_disconnects_client_gracefully();
    test_client_disconnect_keeps_orchestrator_healthy();
    std::cout << "All client_session <-> orchestrator integration tests passed!\n";
    return 0;
}
