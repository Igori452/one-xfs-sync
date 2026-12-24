#include "one-xfs-sync/actors/orchestrator_actor.hpp"

#include <atomic>
#include <cassert>
#include <future>
#include <iostream>

namespace 
{

using namespace std::chrono_literals;

// Обёртка для доступа к protected-методу is_running() в тесте
class testable_orchestrator : public orchestrator_actor<> {
public:
    using orchestrator_actor<>::orchestrator_actor;
    using actor::is_running;
};

// Управляемый подопечный актор для проверки оркестратора
class mock_peer_actor : public supervised_actor {
public:
    std::atomic<int> pings_received{0};
    std::atomic<int> init_count{0};
    std::atomic<int> cleanup_count{0};
    std::atomic<bool> hang_on_restart{false};

    std::promise<void> second_ping_promise;
    std::promise<void> recovered_promise;

    using supervised_actor::supervised_actor;

    // Публичный триггер, чтобы уронить актор из теста через его safe_execute
    void trigger_crash() {
        send(message{sys_pong{nullptr, 0, false}});
    }

protected:
    void on_init() override {
        ++init_count;
    }

    void on_cleanup() noexcept override {
        ++cleanup_count;
    }

    void on_receive(message& msg) override {
        // Если включили имитацию зависания — игнорируем sys_restart
        if (hang_on_restart && std::holds_alternative<sys_restart>(msg)) {
            return;
        }

        // Проверяем приход пингов до передачи в базовый handle_system_message
        if (std::holds_alternative<sys_ping>(msg)) {
            int count = ++pings_received;
            if (count == 2) {
                try { second_ping_promise.set_value(); } catch (...) {}
            }
        }

        bool was_failed = (state_ == state_t::FAILED);
        if (handle_system_message(msg)) {
            // Если мы были в FAILED и обработали sys_restart -> восстановились
            if (was_failed && state_ == state_t::RUNNING) {
                try { recovered_promise.set_value(); } catch (...) {}
            }
            return;
        }

        safe_execute([&]() {
            if (const auto* pong = std::get_if<sys_pong>(&msg); pong && pong->sender == nullptr) {
                throw std::runtime_error("simulated worker crash");
            }
        });
    }
};

void test_orchestrator_actor() {
    // Тест штатных пингов по таймеру и восстановления после сбоя
    {
        std::promise<std::string> fatal_promise;
        auto fatal_cb = [&](std::string_view err) {
            try { fatal_promise.set_value(std::string(err)); } catch (...) {}
        };

        auto orch = std::make_shared<testable_orchestrator>(20ms, fatal_cb);
        auto peer = std::make_shared<mock_peer_actor>(orch);
        orch->add_peer(peer);

        auto second_ping_fut = peer->second_ping_promise.get_future();
        auto recovered_fut   = peer->recovered_promise.get_future();

        peer->start();
        orch->start();

        // Ждём 2-й пинг (доказывает, что on_start отправил 1-й пинг, получил pong и сработал on_timer)
        assert(second_ping_fut.wait_for(500ms) == std::future_status::ready);
        assert(peer->pings_received >= 2);

        // Роняем пир и ждём, пока оркестратор получит sys_actor_failed и перезапустит его
        peer->trigger_crash();
        assert(recovered_fut.wait_for(500ms) == std::future_status::ready);
        assert(peer->cleanup_count == 1);
        assert(peer->init_count >= 1);

        orch->stop();
        peer->stop();
    }

    // Тест фатального останова, если пир не ответил на sys_restart
    {
        std::promise<std::string> fatal_promise;
        auto fatal_fut = fatal_promise.get_future();
        auto fatal_cb = [&](std::string_view err) {
            try { fatal_promise.set_value(std::string(err)); } catch (...) {}
        };

        auto orch = std::make_shared<testable_orchestrator>(20ms, fatal_cb);
        auto peer = std::make_shared<mock_peer_actor>(orch);
        orch->add_peer(peer);

        peer->hang_on_restart = true;
        peer->start();
        orch->start();

        // Роняем пир -> он не ответит на sys_restart -> через ~40-60 мс оркестратор вызовет shutdown
        peer->trigger_crash();
        assert(fatal_fut.wait_for(500ms) == std::future_status::ready);
        assert(!orch->is_running());

        peer->stop();
    }
}

} // namespace

int main() 
{
    test_orchestrator_actor();
    std::cout << "All orchestrator_actor tests passed successfully!\n";
    return 0;
}