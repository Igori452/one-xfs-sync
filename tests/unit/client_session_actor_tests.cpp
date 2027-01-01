#include "one-xfs-sync/actors/client_session_actor.hpp"
#include "one-xfs-sync/utils/net_codec.hpp"
#include "one-xfs-sync/utils/net_framer.hpp"

#include <sys/socket.h>
#include <unistd.h>
#include <cassert>
#include <iostream>

namespace
{

using namespace std::chrono_literals;

// Мок-оркестратор: просто складывает все входящие сообщения в потокобезопасную очередь
class mock_orchestrator_actor : public actor
{
    private:
        void run_loop() noexcept override {}
    protected:
        void on_receive(message&) override {}

    public:
        template <typename MsgT>
        std::optional<MsgT> wait_for_message(std::chrono::milliseconds timeout = 500ms)
        {
            const auto deadline = clock::now() + timeout;
            while (clock::now() < deadline)
            {
                while (auto msg = try_pop_message())
                {
                    if (auto* target = std::get_if<MsgT>(&*msg))
                    {
                        return std::move(*target);
                    }
                }
                std::this_thread::sleep_for(2ms);
            }
            return std::nullopt;
        }
};


// Хелпер: создаёт пару связанных неблокирующих сокетов (серверный уходит в актор, клиентский остаётся в тесте)
std::pair<unique_fd, unique_fd> make_socket_pair()
{
    int sv[2]{-1, -1};
    assert(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv) == 0);
    return {unique_fd(sv[0]), unique_fd(sv[1])};
}

// Хелпер: вычитывает из клиентского сокета одно декодированное сообщение с таймаутом
std::optional<net_codec::net_message> recv_net_msg(int client_fd, net_framer& framer, std::chrono::milliseconds timeout = 500ms)
{
    auto deadline = std::chrono::steady_clock::now() + timeout;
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
            return std::nullopt; // Сокет закрыт удалённой стороной
        }
        else
        {
            assert(errno == EAGAIN || errno == EWOULDBLOCK);
            std::this_thread::sleep_for(5ms);
        }
    }
    return std::nullopt;
}

// Клиент присылает длинный PATH_REQ (> 256 байт, проверка цикла чтения), актор пересылает его в оркестратор
void test_forward_large_path_req_to_orchestrator()
{
    auto orch = std::make_shared<mock_orchestrator_actor>();
    auto session_actor = std::make_shared<client_session_actor>(orch);
    orch->start();
    session_actor->start();

    auto [server_fd, client_fd] = make_socket_pair();
    const uint64_t session_id = 42;
    session_actor->add_new_client(session_id, std::move(server_fd));

    // Путь длиннее 256 байт, чтобы проверить многократный вызов net_loop_try_recv
    const std::string long_path = "/mnt/xfs/storage/" + std::string(400, 'a') + "/target.bin";
    auto req = net_codec::make_path_req(session_id, long_path);
    assert(req.has_value());
    auto encoded = net_codec::encode(*req);
    assert(encoded.has_value());

    // Отправляем по частям (проверка склейки фрагментов во фреймере)
    const std::size_t half = encoded->size() / 2;
    assert(::send(client_fd.get(), encoded->data(), half, 0) == static_cast<ssize_t>(half));
    std::this_thread::sleep_for(10ms);
    assert(::send(client_fd.get(), encoded->data() + half, encoded->size() - half, 0) == static_cast<ssize_t>(encoded->size() - half));

    auto received = orch->wait_for_message<msg_path_req>();
    assert(received.has_value());
    assert(received->session == session_id);
    assert(received->path == long_path);

    session_actor->stop();
    orch->stop();
    std::cout << "[PASS] test_forward_large_path_req_to_orchestrator\n";
}

// Оркестратор присылает msg_path_resp (успех и ошибка) -> клиент получает PATH_RESP_SUCCESS и PATH_RESP_ERROR
void test_send_path_resp_success_and_error()
{
    auto orch = std::make_shared<mock_orchestrator_actor>();
    auto session_actor = std::make_shared<client_session_actor>(orch);
    orch->start();
    session_actor->start();

    auto [server_fd, client_fd] = make_socket_pair();
    const uint64_t session_id = 100;
    session_actor->add_new_client(session_id, std::move(server_fd));
    std::this_thread::sleep_for(15ms); // Даём актору зарегистрировать сокет в epoll

    net_framer client_framer;

    // Успешный ответ
    session_actor->send(message{msg_path_resp{session_id, "/data/ok", true}});
    auto resp_ok = recv_net_msg(client_fd.get(), client_framer);
    assert(resp_ok.has_value());
    assert(resp_ok->type == net_codec::net_message_t::PATH_RESP_SUCCESS);
    assert(resp_ok->session_id == session_id);

    // Ответ с ошибкой
    session_actor->send(message{msg_path_resp{session_id, "/data/fail", false}});
    auto resp_err = recv_net_msg(client_fd.get(), client_framer);
    assert(resp_err.has_value());
    assert(resp_err->type == net_codec::net_message_t::PATH_RESP_ERROR);
    assert(resp_err->session_id == session_id);

    session_actor->stop();
    orch->stop();
    std::cout << "[PASS] test_send_path_resp_success_and_error\n";
}

// Оркестратор принудительно удаляет клиента -> клиент получает STOP_WORK, после чего сокет закрывается
void test_server_initiates_disconnect_sends_stop_work_and_closes()
{
    auto orch = std::make_shared<mock_orchestrator_actor>();
    auto session_actor = std::make_shared<client_session_actor>(orch);
    orch->start();
    session_actor->start();

    auto [server_fd, client_fd] = make_socket_pair();
    const uint64_t session_id = 77;
    session_actor->add_new_client(session_id, std::move(server_fd));
    std::this_thread::sleep_for(15ms);

    session_actor->remove_client(session_id);

    net_framer client_framer;
    auto stop_msg = recv_net_msg(client_fd.get(), client_framer);
    assert(stop_msg.has_value());
    assert(stop_msg->type == net_codec::net_message_t::STOP_WORK);
    assert(stop_msg->session_id == session_id);

    // Проверяем, что сервер закрыл сокет после отправки STOP_WORK (recv вернёт 0 EOF)
    uint8_t dummy = 0;
    ssize_t eof_res = -1;
    for (int i = 0; i < 50; ++i)
    {
        eof_res = ::recv(client_fd.get(), &dummy, 1, 0);
        if (eof_res == 0) break;
        std::this_thread::sleep_for(5ms);
    }
    assert(eof_res == 0);

    session_actor->stop();
    orch->stop();
    std::cout << "[PASS] test_server_initiates_disconnect_sends_stop_work_and_closes\n";
}

// Клиент присылает STOP_WORK -> актор уведомляет оркестратор и закрывает сессию
void test_client_sends_stop_work_notifies_orchestrator()
{
    auto orch = std::make_shared<mock_orchestrator_actor>();
    auto session_actor = std::make_shared<client_session_actor>(orch);
    orch->start();
    session_actor->start();

    auto [server_fd, client_fd] = make_socket_pair();
    const uint64_t session_id = 55;
    session_actor->add_new_client(session_id, std::move(server_fd));

    auto stop_msg = net_codec::make_empty_msg(net_codec::net_message_t::STOP_WORK, session_id);
    assert(stop_msg.has_value());
    auto encoded = net_codec::encode(*stop_msg);
    assert(encoded.has_value());

    assert(::send(client_fd.get(), encoded->data(), encoded->size(), 0) == static_cast<ssize_t>(encoded->size()));

    auto disc = orch->wait_for_message<msg_client_disconnected>();
    assert(disc.has_value());
    assert(disc->session == session_id);

    session_actor->stop();
    orch->stop();
    std::cout << "[PASS] test_client_sends_stop_work_notifies_orchestrator\n";
}

// Клиент молча обрывает TCP-соединение (close) -> epoll ловит DISCONNECT, актор уведомляет оркестратор
void test_client_abrupt_close_notifies_orchestrator()
{
    auto orch = std::make_shared<mock_orchestrator_actor>();
    auto session_actor = std::make_shared<client_session_actor>(orch);
    orch->start();
    session_actor->start();

    auto [server_fd, client_fd] = make_socket_pair();
    const uint64_t session_id = 88;
    session_actor->add_new_client(session_id, std::move(server_fd));
    std::this_thread::sleep_for(15ms);

    // Молча закрываем клиентский конец сокета
    client_fd.reset();

    auto disc = orch->wait_for_message<msg_client_disconnected>();
    assert(disc.has_value());
    assert(disc->session == session_id);

    session_actor->stop();
    orch->stop();
    std::cout << "[PASS] test_client_abrupt_close_notifies_orchestrator\n";
}

} // namespace

int main()
{
    test_forward_large_path_req_to_orchestrator();
    test_send_path_resp_success_and_error();
    test_server_initiates_disconnect_sends_stop_work_and_closes();
    test_client_sends_stop_work_notifies_orchestrator();
    test_client_abrupt_close_notifies_orchestrator();
    std::cout << "All client_session_actor tests passed!\n";
    return 0;
}