#include "one-xfs-sync/core/orchestrator_core.hpp"

#include <cassert>
#include <iostream>

namespace 
{

using namespace std::chrono_literals;

class dummy_actor : public actor {
    private:
        mutable std::mutex mtx_;
        std::condition_variable cv_;
        std::queue<message> received_;

    protected:
        void on_receive(message& msg) override {
            {
                std::lock_guard lock(mtx_);
                received_.push(std::move(msg));
            }
            cv_.notify_one();
        }

    public:
        using actor::is_running;

        std::optional<message> pop_message(std::chrono::milliseconds timeout = 200ms) {
            std::unique_lock lock(mtx_);
            if (!cv_.wait_for(lock, timeout, [this] { return !received_.empty(); })) {
                return std::nullopt;
            }
            message msg = std::move(received_.front());
            received_.pop();
            return msg;
        }

        bool has_messages() const {
            std::lock_guard lock(mtx_);
            return !received_.empty();
        }
};

void test_orchestrator_core() {
    using state_t = orchestrator_core::peer_state;

    auto self    = std::make_shared<dummy_actor>();
    auto peer1   = std::make_shared<dummy_actor>();
    auto unknown = std::make_shared<dummy_actor>();

    self->start();
    peer1->start();
    unknown->start();

    bool fatal_called = false;
    std::string fatal_msg;
    auto fatal_cb = [&](std::string_view err) {
        fatal_called = true;
        fatal_msg = err;
    };

    // 1. Проверка add_peer (nullptr, дубликаты) и работы без set_self
    {
        orchestrator_core core(fatal_cb);
        core.add_peer(nullptr);
        core.add_peer(peer1);
        assert(!core.get_peer_info(unknown).has_value());

        core.handle_all_ping();
        core.handle_timer();

        assert(!peer1->has_messages());
        auto info = core.get_peer_info(peer1);
        assert(info.has_value());
        assert(info->state == state_t::IDLE);
        assert(info->ticks_in_state == 0);
        assert(info->last_seq == 0);
    }

    // 2. Штатный цикл: ping -> повторный add_peer не затирает состояние -> pong -> IDLE
    {
        orchestrator_core core(fatal_cb, self);
        core.add_peer(peer1);

        core.handle_all_ping();
        auto info = core.get_peer_info(peer1);
        assert(info->state == state_t::WAITING_PONG);
        assert(info->ticks_in_state == 0);
        assert(info->last_seq == 1);

        // Повторное добавление того же пира не сбрасывает состояние
        core.add_peer(peer1);
        info = core.get_peer_info(peer1);
        assert(info->state == state_t::WAITING_PONG);
        assert(info->last_seq == 1);

        auto msg = peer1->pop_message();
        assert(msg.has_value());
        assert(std::holds_alternative<sys_ping>(*msg));
        assert(std::get<sys_ping>(*msg).seq == 1);
        assert(!peer1->has_messages());

        // Неверный seq -> игнорируется
        core.handle_pong(sys_pong{peer1, 999, true});
        assert(core.get_peer_info(peer1)->state == state_t::WAITING_PONG);

        // Верный понг -> возврат в IDLE
        core.handle_pong(sys_pong{peer1, 1, true});
        info = core.get_peer_info(peer1);
        assert(info->state == state_t::IDLE);
        assert(info->ticks_in_state == 0);
        assert(info->last_seq == 1);
    }

    // 3. Штатный понг, но актор сообщает о сбое (is_starting = false) -> мгновенный рестарт
    {
        orchestrator_core core(fatal_cb, self);
        core.add_peer(peer1);

        core.handle_ping(peer1);
        assert(peer1->pop_message().has_value()); // забираем sys_ping

        core.handle_pong(sys_pong{peer1, 1, false});

        auto info = core.get_peer_info(peer1);
        assert(info->state == state_t::WAITING_RESTART);
        assert(info->ticks_in_state == 0);

        auto msg = peer1->pop_message();
        assert(msg.has_value());
        assert(std::holds_alternative<sys_restart>(*msg));
    }

    // 4. Таймаут пинга -> 1 тик ожидания -> рестарт -> sys_actor_ready -> восстановление
    {
        orchestrator_core core(fatal_cb, self);
        core.add_peer(peer1);

        // Тик 1: IDLE -> WAITING_PONG (ticks = 0, seq = 1)
        core.handle_timer();
        auto info = core.get_peer_info(peer1);
        assert(info->state == state_t::WAITING_PONG);
        assert(info->ticks_in_state == 0);
        assert(info->last_seq == 1);
        assert(peer1->pop_message().has_value()); // забираем sys_ping

        // Тик 2: 1-й тик ожидания -> ticks становится 1, рестарта ещё нет
        core.handle_timer();
        info = core.get_peer_info(peer1);
        assert(info->state == state_t::WAITING_PONG);
        assert(info->ticks_in_state == 1);
        assert(!peer1->has_messages());

        // Тик 3: таймаут -> уходит sys_restart, переход в WAITING_RESTART
        core.handle_timer();
        info = core.get_peer_info(peer1);
        assert(info->state == state_t::WAITING_RESTART);
        assert(info->ticks_in_state == 0);

        auto msg = peer1->pop_message();
        assert(msg.has_value());
        assert(std::holds_alternative<sys_restart>(*msg));

        // Актор ожил -> возврат в IDLE
        core.handle_actor_ready(sys_actor_ready{peer1});
        info = core.get_peer_info(peer1);
        assert(info->state == state_t::IDLE);
        assert(info->ticks_in_state == 0);

        // Запоздалый sys_actor_ready в состоянии WAITING_PONG игнорируется
        core.handle_ping(peer1);
        assert(peer1->pop_message().has_value());
        core.handle_actor_ready(sys_actor_ready{peer1});
        assert(core.get_peer_info(peer1)->state == state_t::WAITING_PONG);
    }

    // 5. Провал восстановления после рестарта -> вызов shutdown (остановка self)
    {
        self = std::make_shared<dummy_actor>();
        self->start();
        fatal_called = false;

        orchestrator_core core(fatal_cb, self);
        core.add_peer(peer1);

        core.handle_restart(peer1);
        assert(peer1->pop_message().has_value()); // забираем sys_restart

        // 1-й тик ожидания рестарта -> ticks = 1, shutdown ещё не вызван
        core.handle_timer();
        auto info = core.get_peer_info(peer1);
        assert(info->state == state_t::WAITING_RESTART);
        assert(info->ticks_in_state == 1);
        assert(!fatal_called);

        // 2-й тик ожидания рестарта -> фатальный сбой
        core.handle_timer();
        assert(fatal_called);
        assert(!self->is_running());
    }

    self->stop();
    peer1->stop();
    unknown->stop();
}

} // namespace

int main() 
{
    test_orchestrator_core();
    std::cout << "All orchestrator_core tests passed successfully!\n";
    return 0;
}
