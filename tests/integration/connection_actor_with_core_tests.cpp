#include "one-xfs-sync/actors/connection_actor.hpp"
#include "one-xfs-sync/actor/message.hpp"

#include <arpa/inet.h>
#include <cassert>
#include <iostream>

namespace 
{

using namespace std::chrono_literals;

struct sim_socket 
{
    unique_fd fd;
    net_framer framer;

    explicit sim_socket(uint16_t port)
    {
        int sock {::socket(AF_INET, SOCK_STREAM, 0)};
        assert(sock >= 0);

        // Таймаут на чтение, чтобы тест не завис при ошибке сервера
        timeval tv{2, 0};
        ::setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = ::htons(port);
        ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

        assert(::connect(sock, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) == 0);
        fd.reset(sock);
    }

    void send_msg(net_codec::net_message_t type, uint64_t s_id, std::optional<uint16_t> msg = std::nullopt) const
    {
        net_codec::net_message s_msg;
        if (msg.has_value())
        {
            s_msg = *net_codec::make_threads_msg(type, s_id, *msg);
        }
        else 
        {
            s_msg = *net_codec::make_empty_msg(type, s_id);
        }
        auto send_msg {net_codec::encode(s_msg)};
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

    // Проверка, что сервер закрыл соединение (recv вернул 0 — EOF)
    void expect_closed_by_server() const
    {
        uint8_t buf[16];
        ssize_t r {::recv(fd.get(), buf, sizeof(buf), 0)};
        assert(r == 0);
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
        std::optional<client_session> pop_session(
            std::chrono::milliseconds timeout = 1000ms);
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

// Базовый штатный сценарий + проверка живости переданных дескрипторов
void default_test() 
{
    std::size_t threads {8};
    auto orch {std::make_shared<orchestrator_spy>()};
    auto conn {std::make_shared<connection_actor<>>(listen_ports{0, 0}, orch, threads)};

    orch->start();
    conn->start();

    auto ports {conn->active_ports()};
    assert(ports.client_port > 0 && ports.worker_port > 0);

    sim_socket client {ports.client_port};
    auto msg {client.recv_msg()};
    assert(msg.type == net_codec::net_message_t::ALLOC_THREADS_REQ);
    assert(msg.session_id > 0);
    auto* msg_threads {std::get_if<uint16_t>(&(msg.payload))};
    assert(msg_threads);
    assert(*msg_threads == threads);

    client.send_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, msg.session_id, threads);
    
    std::vector<sim_socket> workers;
    workers.reserve(threads);
    for (std::size_t i {0}; i < threads; ++i)
    {
        workers.emplace_back(ports.worker_port);
        workers.back().send_msg(net_codec::net_message_t::REGISTER_WORKER, msg.session_id);
    }

    // Клиент получает финальное подтверждение OK
    auto ok_msg {client.recv_msg()};
    assert(ok_msg.type == net_codec::net_message_t::OK);
    assert(ok_msg.session_id == msg.session_id);

    // Оркестратор забирает готовую сессию
    auto session {orch->pop_session()};
    assert(session.has_value());
    assert(session->real_threads_count == threads);
    assert(session->session_id == msg.session_id);
    assert(session->connection_pool.size() == threads);

    // Проверяем, что сокеты ушли из epoll коннектора и работают на стороне оркестратора
    const uint8_t test_byte = 0x42;
    assert(::write(session->connection_pool[0].get(), &test_byte, 1) == 1);
    uint8_t received = 0;
    assert(::recv(workers[0].fd.get(), &received, 1, 0) == 1);
    assert(received == 0x42);

    conn->stop();
    orch->stop();
    std::cout << "[PASS] default_test\n";
}

// Согласование меньшего количества потоков, чем предложил сервер
void test_negotiated_fewer_threads()
{
    auto orch {std::make_shared<orchestrator_spy>()};
    auto conn {std::make_shared<connection_actor<>>(listen_ports{0, 0}, orch, 16)};

    orch->start();
    conn->start();
    auto ports {conn->active_ports()};

    sim_socket client {ports.client_port};
    auto req {client.recv_msg()};
    auto* msg_threads {std::get_if<uint16_t>(&(req.payload))};
    assert(msg_threads);
    assert(*msg_threads == 16);

    const uint16_t agreed = 2;
    client.send_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, req.session_id, agreed);

    sim_socket w1 {ports.worker_port};
    sim_socket w2 {ports.worker_port};
    w1.send_msg(net_codec::net_message_t::REGISTER_WORKER, req.session_id);
    w2.send_msg(net_codec::net_message_t::REGISTER_WORKER, req.session_id);

    auto ok {client.recv_msg()};
    assert(ok.type == net_codec::net_message_t::OK);

    auto session {orch->pop_session()};
    assert(session.has_value());
    assert(session->real_threads_count == agreed);
    assert(session->connection_pool.size() == agreed);

    conn->stop();
    orch->stop();
    std::cout << "[PASS] test_negotiated_fewer_threads\n";
}

// Одновременная работа нескольких клиентов вперемешку
void test_concurrent_clients_interleaved()
{
    auto orch {std::make_shared<orchestrator_spy>()};
    auto conn {std::make_shared<connection_actor<>>(listen_ports{0, 0}, orch, 4)};

    orch->start();
    conn->start();
    auto ports {conn->active_ports()};

    sim_socket c1 {ports.client_port};
    sim_socket c2 {ports.client_port};

    auto req1 {c1.recv_msg()};
    auto req2 {c2.recv_msg()};
    assert(req1.session_id != req2.session_id);

    // Клиент 2 отвечает первым, клиент 1 — вторым
    c2.send_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, req2.session_id, 1);
    c1.send_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, req1.session_id, 2);

    // Воркеры подключаются вперемешку
    sim_socket w1_a {ports.worker_port};
    sim_socket w2_a {ports.worker_port};
    sim_socket w1_b {ports.worker_port};

    w1_a.send_msg(net_codec::net_message_t::REGISTER_WORKER, req1.session_id);
    w2_a.send_msg(net_codec::net_message_t::REGISTER_WORKER, req2.session_id); // Сессия 2 готова первой

    auto ok2 {c2.recv_msg()};
    assert(ok2.type == net_codec::net_message_t::OK);

    auto sess_first {orch->pop_session()};
    assert(sess_first.has_value());
    assert(sess_first->session_id == req2.session_id);
    assert(sess_first->connection_pool.size() == 1);

    // Дорегистрируем второго воркера для клиента 1
    w1_b.send_msg(net_codec::net_message_t::REGISTER_WORKER, req1.session_id);
    auto ok1 {c1.recv_msg()};
    assert(ok1.type == net_codec::net_message_t::OK);

    auto sess_second {orch->pop_session()};
    assert(sess_second.has_value());
    assert(sess_second->session_id == req1.session_id);
    assert(sess_second->connection_pool.size() == 2);

    conn->stop();
    orch->stop();
    std::cout << "[PASS] test_concurrent_clients_interleaved\n";
}

// Изоляция сбоев: битые пакеты и обрыв одного клиента не мешают остальным
void test_disconnect_and_garbage_isolation()
{
    auto orch {std::make_shared<orchestrator_spy>()};
    auto conn {std::make_shared<connection_actor<>>(listen_ports{0, 0}, orch, 4)};

    orch->start();
    conn->start();
    auto ports {conn->active_ports()};

    // Открываем все сокеты заранее, чтобы каждому достался уникальный fd
    // и не происходило переиспользование закрытых дескрипторов во время работы epoll-потока
    sim_socket bad_client  {ports.client_port};
    sim_socket wrk_orphan  {ports.worker_port};
    sim_socket drop_client {ports.client_port};
    sim_socket good_client {ports.client_port};
    sim_socket good_worker {ports.worker_port};

    // Нарушитель 1: шлёт мусор вместо ALLOC_THREADS_RESP
    (void)bad_client.recv_msg();
    std::vector<uint8_t> garbage(net_codec::get_header_size(), 0xFF);
    assert(::send(bad_client.fd.get(), garbage.data(), garbage.size(), 0) == static_cast<ssize_t>(garbage.size()));
    bad_client.expect_closed_by_server(); // Сервер должен закрыть его сокет

    // Нарушитель 2: начинает сессию на 2 воркера, подключает 1 и обрывается
    auto drop_req {drop_client.recv_msg()};
    drop_client.send_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, drop_req.session_id, 2);
    wrk_orphan.send_msg(net_codec::net_message_t::REGISTER_WORKER, drop_req.session_id);

    // Отправляем FIN (обрыв соединения), сохраняя дескриптор занятым до конца теста
    ::shutdown(drop_client.fd.get(), SHUT_RDWR);

    // Привязанный воркер должен быть автоматически закрыт сервером при разрыве клиента
    wrk_orphan.expect_closed_by_server();

    // В оркестратор не должно попасть ни одной мусорной сессии
    assert(!orch->pop_session(50ms).has_value());

    // Нормальный клиент после всех аварий работает штатно
    auto good_req {good_client.recv_msg()};
    good_client.send_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, good_req.session_id, 1);
    good_worker.send_msg(net_codec::net_message_t::REGISTER_WORKER, good_req.session_id);

    assert(good_client.recv_msg().type== net_codec::net_message_t::OK);
    auto good_sess {orch->pop_session()};
    assert(good_sess.has_value());
    assert(good_sess->session_id == good_req.session_id);

    conn->stop();
    orch->stop();
    std::cout << "[PASS] test_disconnect_and_garbage_isolation\n";
}

// Фрагментация TCP-потока: отправка кадра по 1 байту
void test_fragmented_tcp_stream()
{
    auto orch {std::make_shared<orchestrator_spy>()};
    auto conn {std::make_shared<connection_actor<>>(listen_ports{0, 0}, orch, 4)};

    orch->start();
    conn->start();
    auto ports {conn->active_ports()};

    sim_socket client {ports.client_port};
    auto req {client.recv_msg()};

    auto resp = net_codec::make_threads_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, req.session_id, 1);
    assert(resp.has_value());
    auto encoded = net_codec::encode(*resp);
    assert(encoded.has_value());

    // Отправляем по 1 байту с небольшой паузой
    for (uint8_t byte : *encoded)
    {
        assert(::send(client.fd.get(), &byte, 1, 0) == 1);
        std::this_thread::sleep_for(1ms);
    }

    sim_socket worker {ports.worker_port};
    worker.send_msg(net_codec::net_message_t::REGISTER_WORKER, req.session_id);

    assert(client.recv_msg().type == net_codec::net_message_t::OK);
    auto session {orch->pop_session()};
    assert(session.has_value());

    conn->stop();
    orch->stop();
    std::cout << "[PASS] test_fragmented_tcp_stream\n";
}

// Воркеры подключаются раньше ответа клиента (и попытка преждевременной регистрации)
void test_workers_arrive_before_client_resp()
{
    auto orch {std::make_shared<orchestrator_spy>()};
    auto conn {std::make_shared<connection_actor<>>(listen_ports{0, 0}, orch, 4)};

    orch->start();
    conn->start();
    auto ports {conn->active_ports()};

    // Воркеры открывают TCP-соединения ещё до подключения клиента
    sim_socket early_w1 {ports.worker_port};
    sim_socket early_w2 {ports.worker_port};
    sim_socket impatient_w {ports.worker_port};

    // Подключается клиент, получает ALLOC_THREADS_REQ (session_id), но пока НЕ отвечает
    sim_socket client {ports.client_port};
    auto req {client.recv_msg()};

    // Нетерпеливый воркер шлёт REGISTER_WORKER до ALLOC_THREADS_RESP -> должен быть закрыт сервером
    impatient_w.send_msg(net_codec::net_message_t::REGISTER_WORKER, req.session_id);
    impatient_w.expect_closed_by_server();

    // Теперь клиент присылает ALLOC_THREADS_RESP на 2 потока, а ждавшие воркеры регистрируются
    client.send_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, req.session_id, 2);
    std::this_thread::sleep_for(10ms); // Даём epoll сервера гарантированно обработать ответ клиента раньше воркеров
    early_w1.send_msg(net_codec::net_message_t::REGISTER_WORKER, req.session_id);
    early_w2.send_msg(net_codec::net_message_t::REGISTER_WORKER, req.session_id);


    assert(client.recv_msg().type == net_codec::net_message_t::OK);

    auto session {orch->pop_session()};
    assert(session.has_value());
    assert(session->session_id == req.session_id);
    assert(session->connection_pool.size() == 2);

    conn->stop();
    orch->stop();
    std::cout << "[PASS] test_workers_arrive_before_client_resp\n";
}


} // namespace

int main()
{
    default_test();
    test_negotiated_fewer_threads();
    test_concurrent_clients_interleaved();
    test_disconnect_and_garbage_isolation();
    test_fragmented_tcp_stream();
    test_workers_arrive_before_client_resp();

    std::cout << "\nAll connection_actor integration tests passed successfully!\n";
    return 0;
}