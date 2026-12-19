#include "one-xfs-sync/actors/connection_actor.hpp"

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>

#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <span>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace {

using namespace std::chrono_literals;

// Dummy-оркестратор
class dummy_orchestrator : public actor 
{
    protected:
        void on_receive(const message&) override {}
};

// Контекст spy
struct spy_state {
    mutable std::mutex mtx;
    std::condition_variable cv;

    std::vector<std::pair<int, fd_type>> new_connections;
    std::vector<std::pair<int, std::vector<uint8_t>>> data_received;
    std::vector<int> disconnected;
    std::vector<int> ready_connections;

    std::queue<std::optional<core_reply>> new_connections_response;
    std::queue<std::queue<core_reply>> data_received_response;
    std::unordered_set<int> clients_ready_response;
    std::unordered_map<int, client_session> ready_connections_response;

    template <typename Pred>
    bool wait_until(Pred&& pred, std::chrono::milliseconds timeout = 1000ms) {
        std::unique_lock lock(mtx);
        return cv.wait_for(lock, timeout, std::forward<Pred>(pred));
    }
};

// Spy-класс
class connection_spy {
    std::shared_ptr<spy_state> state_;

public:
    explicit connection_spy(std::shared_ptr<spy_state> state)
        : state_(std::move(state)) {}

    std::optional<core_reply> on_new_connection(int fd, fd_type type) {
        std::lock_guard lock(state_->mtx);
        state_->new_connections.emplace_back(fd, type);
        state_->cv.notify_all();

        if (state_->new_connections_response.empty()) return std::nullopt;
        auto resp = std::move(state_->new_connections_response.front());
        state_->new_connections_response.pop();
        return resp;
    }

    std::queue<core_reply> on_data_received(int fd, std::span<const uint8_t> data) {
        std::lock_guard lock(state_->mtx);
        state_->data_received.emplace_back(fd, std::vector<uint8_t>(data.begin(), data.end()));
        state_->cv.notify_all();

        if (state_->data_received_response.empty()) return {};
        auto resp = std::move(state_->data_received_response.front());
        state_->data_received_response.pop();
        return resp;
    }

    std::optional<core_reply> on_disconnect(int fd) {
        std::lock_guard lock(state_->mtx);
        state_->disconnected.push_back(fd);
        state_->cv.notify_all();
        return std::nullopt;
    }

    bool client_is_ready(int client_fd) const {
        std::lock_guard lock(state_->mtx);
        return state_->clients_ready_response.contains(client_fd);
    }

    std::optional<client_session> take_ready_connection(int client_fd) {
        std::lock_guard lock(state_->mtx);
        state_->ready_connections.push_back(client_fd);
        state_->cv.notify_all();

        auto it = state_->ready_connections_response.find(client_fd);
        if (it == state_->ready_connections_response.end()) return std::nullopt;

        auto session = std::move(it->second);
        state_->ready_connections_response.erase(it);
        state_->clients_ready_response.erase(client_fd);
        return session;
    }
};

// Сетевые хелперы для тестов
struct unique_fd {
    int fd{-1};
    explicit unique_fd(int f = -1) : fd(f) {}
    ~unique_fd() { if (fd >= 0) ::close(fd); }

    unique_fd(const unique_fd&) = delete;
    unique_fd& operator=(const unique_fd&) = delete;

    unique_fd(unique_fd&& other) noexcept : fd(other.release()) {}
    unique_fd& operator=(unique_fd&& other) noexcept {
        if (this != &other) {
            if (fd >= 0) ::close(fd);
            fd = other.release();
        }
        return *this;
    }

    int release() noexcept { int tmp = fd; fd = -1; return tmp; }
};

// Создает неблокирующий listen-сокет на случайном свободном порту localhost
std::pair<unique_fd, uint16_t> make_listen_socket() {
    int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    assert(fd >= 0);

    int opt = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;

    assert(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
    assert(::listen(fd, 16) == 0);

    socklen_t len = sizeof(addr);
    assert(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) == 0);

    return std::pair{unique_fd(fd), ntohs(addr.sin_port)};
}

// Подключает тестового клиента к указанному порту
unique_fd connect_to(uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);

    assert(::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
    return unique_fd(fd);
}

// Тесты

// Разделение входящих подключений на CLIENT_FD и WORKER_FD
void test_accept_client_and_worker() {
    auto [client_listen, client_port] = make_listen_socket();
    auto [worker_listen, worker_port] = make_listen_socket();

    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(
        client_listen.release(),
        worker_listen.release(),
        orch,
        state
    );
    actor.start();

    auto client_sock = connect_to(client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    assert(state->new_connections[0].second == fd_type::CLIENT_FD);

    auto worker_sock = connect_to(worker_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 2; }));
    assert(state->new_connections[1].second == fd_type::WORKER_FD);

    actor.stop();
}

// Прием данных от клиента и отправка ответа через net_dispatcher
void test_receive_and_send_reply() {
    auto [client_listen, client_port] = make_listen_socket();
    auto [worker_listen, _] = make_listen_socket();

    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(
        client_listen.release(),
        worker_listen.release(),
        orch,
        state
    );
    actor.start();

    auto client_sock = connect_to(client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    int accepted_fd = state->new_connections[0].first;

    // Готовим ответ ядра для этого accepted_fd
    net_codec::net_message reply_msg{};
    reply_msg.net_message_t_ = net_codec::net_message_t::OK;
    reply_msg.session_id_ = 42;

    {
        std::lock_guard lock(state->mtx);
        std::queue<core_reply> q;
        q.push(core_reply{accepted_fd, reply_msg, false});
        state->data_received_response.push(std::move(q));
    }

    // Отправляем любые байты от имени клиента
    const uint8_t payload[] = {0x01, 0x02, 0x03};
    assert(::send(client_sock.fd, payload, sizeof(payload), 0) == sizeof(payload));

    // Ждем, пока актор передаст байты в ядро
    assert(state->wait_until([&] { return state->data_received.size() == 1; }));
    assert(state->data_received[0].first == accepted_fd);
    assert((state->data_received[0].second == std::vector<uint8_t>{0x01, 0x02, 0x03}));

    // Читаем ответ на стороне клиента
    uint8_t recv_buf[64]{};
    ssize_t n = ::recv(client_sock.fd, recv_buf, sizeof(recv_buf), 0);
    assert(n > 0);

    actor.stop();
}

// Принудительное закрытие сокета по команде ядра
void test_force_close_by_core() {
    auto [client_listen, client_port] = make_listen_socket();
    auto [worker_listen, _] = make_listen_socket();

    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(
        client_listen.release(),
        worker_listen.release(),
        orch,
        state
    );
    actor.start();

    auto client_sock = connect_to(client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    int accepted_fd = state->new_connections[0].first;

    {
        std::lock_guard lock(state->mtx);
        std::queue<core_reply> q;
        q.push(core_reply{accepted_fd, std::nullopt, true});
        state->data_received_response.push(std::move(q));
    }

    const uint8_t ping = 0xFF;
    assert(::send(client_sock.fd, &ping, 1, 0) == 1);

    // Клиент должен получить EOF (recv вернет 0), когда актор закроет сокет
    uint8_t buf[8];
    ssize_t n = ::recv(client_sock.fd, buf, sizeof(buf), 0);
    assert(n == 0);

    actor.stop();
}

// Обработка разрыва соединения со стороны клиента (EOF)
void test_client_disconnect() {
    auto [client_listen, client_port] = make_listen_socket();
    auto [worker_listen, _] = make_listen_socket();

    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(
        client_listen.release(),
        worker_listen.release(),
        orch,
        state
    );
    actor.start();

    int accepted_fd = -1;
    {
        auto client_sock = connect_to(client_port);
        assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
        accepted_fd = state->new_connections[0].first;
        // client_sock закрывается при выходе из блока -> уходит FIN
    }

    assert(state->wait_until([&] { return state->disconnected.size() == 1; }));
    assert(state->wait_until([&] { return state->disconnected.size() == 1; }));
    assert(state->disconnected[0] == accepted_fd);

    actor.stop();
}

// Исключение сокетов из epoll актора, когда клиент перешел в состояние ready
void test_ready_connection_removed_from_epoll() {
    auto [client_listen, client_port] = make_listen_socket();
    auto [worker_listen, worker_port] = make_listen_socket();

    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(
        client_listen.release(),
        worker_listen.release(),
        orch,
        state
    );
    actor.start();

    auto client_sock = connect_to(client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    int client_fd = state->new_connections[0].first;

    auto worker_sock = connect_to(worker_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 2; }));
    int worker_fd = state->new_connections[1].first;

    // Настраиваем ядро так, чтобы после следующего пакета клиент стал ready
    net_codec::net_message ok_msg{};
    ok_msg.net_message_t_ = net_codec::net_message_t::OK;
    ok_msg.session_id_ = 1;

    client_session session{client_fd, ok_msg.session_id_, 1};
    session.connection_pool.push_back(worker_fd);

    {
        std::lock_guard lock(state->mtx);
        std::queue<core_reply> q;
        q.push(core_reply{client_fd, ok_msg, false});
        state->data_received_response.push(std::move(q));

        state->clients_ready_response.insert(client_fd);
        state->ready_connections_response.emplace(client_fd, std::move(session));
    }

    const uint8_t trigger = 0x01;
    assert(::send(client_sock.fd, &trigger, 1, 0) == 1);

    // Ждем, пока актор заберет готовую сессию
    assert(state->wait_until([&] { return state->ready_connections.size() == 1; }));
    assert(state->ready_connections[0] == client_fd);

    // Проверяем, что сокеты удалены из epoll актора (net_loop_remove_fd)
    const uint8_t extra_data = 0xAA;
    assert(::send(worker_sock.fd, &extra_data, 1, 0) == 1);

    // Короткая пауза только для негативной проверки
    bool unexpected = state->wait_until([&] { return state->data_received.size() > 1; }, 50ms);
    assert(!unexpected);

    actor.stop();
}

// Отправка приветственного сообщения сразу в момент accept (on_new_connection возвращает msg)
void test_welcome_message_on_accept() {
    auto [client_listen, client_port] = make_listen_socket();
    auto [worker_listen, _] = make_listen_socket();

    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(
        client_listen.release(),
        worker_listen.release(),
        orch,
        state
    );

    int probe_fd = ::dup(0);
    assert(probe_fd >= 0);
    ::close(probe_fd);

    int expected_fd = probe_fd + 1;

    net_codec::net_message welcome_msg{};
    welcome_msg.net_message_t_ = net_codec::net_message_t::OK;
    welcome_msg.session_id_ = 777;

    {
        std::lock_guard lock(state->mtx);
        state->new_connections_response.push(core_reply{expected_fd, welcome_msg, false});
    }

    actor.start();

    auto client_sock = connect_to(client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    assert(state->new_connections[0].first == expected_fd);

    uint8_t recv_buf[64]{};
    ssize_t n = ::recv(client_sock.fd, recv_buf, sizeof(recv_buf), 0);
    assert(n > 0);

    actor.stop();
}

// Очередь из нескольких ответов за один входящий пакет
void test_multiple_replies_in_one_batch() {
    auto [client_listen, client_port] = make_listen_socket();
    auto [worker_listen, worker_port] = make_listen_socket();

    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(
        client_listen.release(),
        worker_listen.release(),
        orch,
        state
    );
    actor.start();

    auto client_sock = connect_to(client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    int client_fd = state->new_connections[0].first;

    auto worker_sock = connect_to(worker_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 2; }));
    int worker_fd = state->new_connections[1].first;

    net_codec::net_message msg_to_client{};
    msg_to_client.net_message_t_ = net_codec::net_message_t::OK;
    msg_to_client.session_id_ = 10;

    net_codec::net_message msg_to_worker{};
    msg_to_worker.net_message_t_ = net_codec::net_message_t::OK;
    msg_to_worker.session_id_ = 20;

    // Кладем в очередь сразу два ответа на один приход данных от клиента
    {
        std::lock_guard lock(state->mtx);
        std::queue<core_reply> q;
        q.push(core_reply{client_fd, msg_to_client, false});
        q.push(core_reply{worker_fd, msg_to_worker, false});
        state->data_received_response.push(std::move(q));
    }

    const uint8_t payload = 0x55;
    assert(::send(client_sock.fd, &payload, 1, 0) == 1);

    // Оба участника должны получить свои пакеты
    uint8_t buf_client[64]{};
    ssize_t n1 = ::recv(client_sock.fd, buf_client, sizeof(buf_client), 0);
    assert(n1 > 0);

    uint8_t buf_worker[64]{};
    ssize_t n2 = ::recv(worker_sock.fd, buf_worker, sizeof(buf_worker), 0);
    assert(n2 > 0);

    actor.stop();
}

// Отправка сообщения с последующим автоматическим закрытием сокета
void test_send_message_and_close_fd() {
    auto [client_listen, client_port] = make_listen_socket();
    auto [worker_listen, _] = make_listen_socket();

    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(
        client_listen.release(),
        worker_listen.release(),
        orch,
        state
    );
    actor.start();

    auto client_sock = connect_to(client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    int accepted_fd = state->new_connections[0].first;

    net_codec::net_message err_msg{};
    err_msg.net_message_t_ = net_codec::net_message_t::OK;
    err_msg.session_id_ = 99;

    // Передаем и сообщение, и флаг close_fd = true
    {
        std::lock_guard lock(state->mtx);
        std::queue<core_reply> q;
        q.push(core_reply{accepted_fd, err_msg, true});
        state->data_received_response.push(std::move(q));
    }

    const uint8_t payload = 0x11;
    assert(::send(client_sock.fd, &payload, 1, 0) == 1);

    // Сначала клиент должен вычитать само сообщение
    uint8_t recv_buf[64]{};
    ssize_t n1 = ::recv(client_sock.fd, recv_buf, sizeof(recv_buf), 0);
    assert(n1 > 0);

    // Сразу следом сокет должен закрыться актором (следующий recv вернет 0 — EOF)
    ssize_t n2 = ::recv(client_sock.fd, recv_buf, sizeof(recv_buf), 0);
    assert(n2 == 0);

    actor.stop();
}


} // namespace

int main() {
    test_accept_client_and_worker();
    test_receive_and_send_reply();
    test_force_close_by_core();
    test_client_disconnect();
    test_ready_connection_removed_from_epoll();
    test_welcome_message_on_accept();
    test_multiple_replies_in_one_batch();
    test_send_message_and_close_fd();

    std::cout << "All 8 connection_actor unit tests passed!\n";
    return 0;
}