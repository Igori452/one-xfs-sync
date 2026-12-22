#include "one-xfs-sync/actors/connection_actor.hpp"
#include "one-xfs-sync/utils/unique_fd.hpp"

#include <cassert>
#include <iostream>
#include <netinet/in.h>
#include <unordered_map>
#include <unordered_set>

namespace {

using namespace std::chrono_literals;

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

    // Удерживаем unique_fd, переданные в on_new_connection, чтобы сокеты оставались открытыми до disconnect/clear
    std::unordered_map<int, unique_fd> held_fds;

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

// Spy-класс, удовлетворяющий концепту connection_core_case
class connection_spy {
    std::shared_ptr<spy_state> state_;

public:
    explicit connection_spy(std::shared_ptr<spy_state> state)
        : state_(std::move(state)) {}

    std::optional<core_reply> on_new_connection(unique_fd fd, fd_type type) {
        std::lock_guard lock(state_->mtx);
        int raw_fd = fd.get();
        state_->held_fds.emplace(raw_fd, std::move(fd));
        state_->new_connections.emplace_back(raw_fd, type);
        state_->cv.notify_all();

        if (state_->new_connections_response.empty()) return std::nullopt;
        auto resp = std::move(state_->new_connections_response.front());
        state_->new_connections_response.pop();
        if (resp && resp->target_fd == -1) {
            resp->target_fd = raw_fd; // Подставляем реальный принятый fd
        }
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

    void on_disconnect(int fd) {
        std::lock_guard lock(state_->mtx);
        state_->held_fds.erase(fd); // Имитируем RAII-закрытие сокета при отключении
        state_->disconnected.push_back(fd);
        state_->cv.notify_all();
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

    void clear_all_clients() noexcept {
        std::lock_guard lock(state_->mtx);
        state_->held_fds.clear();
        state_->clients_ready_response.clear();
        state_->ready_connections_response.clear();
    }
};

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

// Разделение входящих подключений на CLIENT_FD и WORKER_FD
void test_accept_client_and_worker() {
    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(listen_ports{0, 0}, orch, state);
    auto ports = actor.active_ports();
    assert(ports.client_port > 0 && ports.worker_port > 0);

    actor.start();

    auto client_sock = connect_to(ports.client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    assert(state->new_connections[0].second == fd_type::CLIENT_FD);

    auto worker_sock = connect_to(ports.worker_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 2; }));
    assert(state->new_connections[1].second == fd_type::WORKER_FD);

    actor.stop();
}

// Прием данных от клиента и отправка ответа через net_dispatcher
void test_receive_and_send_reply() {
    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(listen_ports{0, 0}, orch, state);
    auto ports = actor.active_ports();
    actor.start();

    auto client_sock = connect_to(ports.client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    int accepted_fd = state->new_connections[0].first;

    net_codec::net_message reply_msg{};
    reply_msg.net_message_t_ = net_codec::net_message_t::OK;
    reply_msg.session_id_ = 42;

    {
        std::lock_guard lock(state->mtx);
        std::queue<core_reply> q;
        q.push(core_reply{accepted_fd, reply_msg});
        state->data_received_response.push(std::move(q));
    }

    const uint8_t payload[] = {0x01, 0x02, 0x03};
    assert(::send(client_sock.get(), payload, sizeof(payload), 0) == sizeof(payload));

    assert(state->wait_until([&] { return state->data_received.size() == 1; }));
    assert(state->data_received[0].first == accepted_fd);
    assert((state->data_received[0].second == std::vector<uint8_t>{0x01, 0x02, 0x03}));

    uint8_t recv_buf[64]{};
    ssize_t n = ::recv(client_sock.get(), recv_buf, sizeof(recv_buf), 0);
    assert(n > 0);

    actor.stop();
}

// Обработка разрыва соединения со стороны клиента (EOF)
void test_client_disconnect() {
    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(listen_ports{0, 0}, orch, state);
    auto ports = actor.active_ports();
    actor.start();

    int accepted_fd = -1;
    {
        auto client_sock = connect_to(ports.client_port);
        assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
        accepted_fd = state->new_connections[0].first;
    } // client_sock закрывается при выходе из блока -> уходит FIN

    assert(state->wait_until([&] { return state->disconnected.size() == 1; }));
    assert(state->disconnected[0] == accepted_fd);

    actor.stop();
}

// Исключение сокетов из epoll актора, когда клиент перешел в состояние ready
void test_ready_connection_removed_from_epoll() {
    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(listen_ports{0, 0}, orch, state);
    auto ports = actor.active_ports();
    actor.start();

    auto client_sock = connect_to(ports.client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    int client_fd = state->new_connections[0].first;

    auto worker_sock = connect_to(ports.worker_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 2; }));
    int worker_fd = state->new_connections[1].first;

    net_codec::net_message ok_msg{};
    ok_msg.net_message_t_ = net_codec::net_message_t::OK;
    ok_msg.session_id_ = 1;

    // Передаем владение unique_fd из held_fds в готовую client_session (как это делает реальный connection_core)
    {
        std::lock_guard lock(state->mtx);
        unique_fd ctrl_ufd = std::move(state->held_fds.at(client_fd));
        unique_fd wrk_ufd = std::move(state->held_fds.at(worker_fd));
        state->held_fds.erase(client_fd);
        state->held_fds.erase(worker_fd);

        client_session session{std::move(ctrl_ufd), ok_msg.session_id_, 1};
        session.connection_pool.push_back(std::move(wrk_ufd));

        std::queue<core_reply> q;
        q.push(core_reply{client_fd, ok_msg});
        state->data_received_response.push(std::move(q));

        state->clients_ready_response.insert(client_fd);
        state->ready_connections_response.emplace(client_fd, std::move(session));
    }

    const uint8_t trigger = 0x01;
    assert(::send(client_sock.get(), &trigger, 1, 0) == 1);

    assert(state->wait_until([&] { return state->ready_connections.size() == 1; }));
    assert(state->ready_connections[0] == client_fd);

    // Проверяем, что сокеты удалены из epoll актора (новые байты не триггерят on_data_received)
    const uint8_t extra_data = 0xAA;
    assert(::send(worker_sock.get(), &extra_data, 1, 0) == 1);

    bool unexpected = state->wait_until([&] { return state->data_received.size() > 1; }, 50ms);
    assert(!unexpected);

    actor.stop();
}

// Отправка приветственного сообщения сразу в момент accept (on_new_connection возвращает msg)
void test_welcome_message_on_accept() {
    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(listen_ports{0, 0}, orch, state);
    auto ports = actor.active_ports();

    net_codec::net_message welcome_msg{};
    welcome_msg.net_message_t_ = net_codec::net_message_t::OK;
    welcome_msg.session_id_ = 777;

    {
        std::lock_guard lock(state->mtx);
        state->new_connections_response.push(core_reply{-1, welcome_msg});
    }

    actor.start();

    auto client_sock = connect_to(ports.client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));

    uint8_t recv_buf[64]{};
    ssize_t n = ::recv(client_sock.get(), recv_buf, sizeof(recv_buf), 0);
    assert(n > 0);

    actor.stop();
}

// Очередь из нескольких ответов за один входящий пакет
void test_multiple_replies_in_one_batch() {
    auto state = std::make_shared<spy_state>();
    auto orch = std::make_shared<dummy_orchestrator>();

    connection_actor<connection_spy> actor(listen_ports{0, 0}, orch, state);
    auto ports = actor.active_ports();
    actor.start();

    auto client_sock = connect_to(ports.client_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 1; }));
    int client_fd = state->new_connections[0].first;

    auto worker_sock = connect_to(ports.worker_port);
    assert(state->wait_until([&] { return state->new_connections.size() == 2; }));
    int worker_fd = state->new_connections[1].first;

    net_codec::net_message msg_to_client{};
    msg_to_client.net_message_t_ = net_codec::net_message_t::OK;
    msg_to_client.session_id_ = 10;

    net_codec::net_message msg_to_worker{};
    msg_to_worker.net_message_t_ = net_codec::net_message_t::OK;
    msg_to_worker.session_id_ = 20;

    {
        std::lock_guard lock(state->mtx);
        std::queue<core_reply> q;
        q.push(core_reply{client_fd, msg_to_client});
        q.push(core_reply{worker_fd, msg_to_worker});
        state->data_received_response.push(std::move(q));
    }

    const uint8_t payload = 0x55;
    assert(::send(client_sock.get(), &payload, 1, 0) == 1);

    uint8_t buf_client[64]{};
    ssize_t n1 = ::recv(client_sock.get(), buf_client, sizeof(buf_client), 0);
    assert(n1 > 0);

    uint8_t buf_worker[64]{};
    ssize_t n2 = ::recv(worker_sock.get(), buf_worker, sizeof(buf_worker), 0);
    assert(n2 > 0);

    actor.stop();
}

} // namespace

int main() {
    test_accept_client_and_worker();
    test_receive_and_send_reply();
    test_client_disconnect();
    test_ready_connection_removed_from_epoll();
    test_welcome_message_on_accept();
    test_multiple_replies_in_one_batch();

    std::cout << "All connection_actor unit tests passed!\n";
    return 0;
}
