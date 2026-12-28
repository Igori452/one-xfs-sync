#include "one-xfs-sync/core/orchestrator_core.hpp"

#include <cassert>
#include <iostream>

namespace 
{

using namespace std::chrono_literals;

class dummy_actor : public actor {
    protected:
        void on_receive(message&) override {}

    public:
        using actor::is_running;
        using actor::try_pop_message;

        // Хелпер с ожиданием
        std::optional<message> pop_message(std::chrono::milliseconds timeout = 200ms) {
            auto deadline = clock::now() + timeout;
            while (clock::now() < deadline) {
                if (auto msg = try_pop_message(); msg.has_value()) {
                    return msg;
                }
                std::this_thread::sleep_for(1ms);
            }
            return try_pop_message();
        }

        bool has_messages() {
            auto msg = try_pop_message();
            if (!msg.has_value()) return false;
            send(std::move(*msg));
            return true;
        }
};

void test_orchestrator_core() {
    using state_t = orchestrator_core::peer_state;

    constexpr auto main_role    = actor_role::CONNECTION_ACTOR;
    constexpr auto missing_role = actor_role::CLIENT_SESSION_ACTOR;

    auto self  = std::make_shared<dummy_actor>();
    auto peer1 = std::make_shared<dummy_actor>();

    bool fatal_called = false;
    std::string fatal_msg;
    auto fatal_cb = [&](std::string_view err) {
        fatal_called = true;
        fatal_msg = err;
    };

    // Проверка add_peer (nullptr, дубликаты) и работы без set_self
    {
        orchestrator_core core(fatal_cb);
        core.add_peer(nullptr, main_role);
        assert(!core.get_peer_info(main_role).has_value());

        core.add_peer(peer1, main_role);
        assert(!core.get_peer_info(missing_role).has_value());

        core.handle_all_ping();
        core.handle_timer();

        assert(!peer1->has_messages());
        auto info = core.get_peer_info(main_role);
        assert(info.has_value());
        assert(info->state == state_t::IDLE);
        assert(info->ticks_in_state == 0);
        assert(info->last_seq == 0);
    }

    // Штатный цикл: ping -> повторный add_peer не затирает состояние -> pong -> IDLE
    {
        orchestrator_core core(fatal_cb, self);
        core.add_peer(peer1, main_role);

        core.handle_all_ping();
        auto info = core.get_peer_info(main_role);
        assert(info->state == state_t::WAITING_PONG);
        assert(info->ticks_in_state == 0);
        assert(info->last_seq == 1);

        // Повторное добавление той же роли не сбрасывает состояние
        core.add_peer(peer1, main_role);
        info = core.get_peer_info(main_role);
        assert(info->state == state_t::WAITING_PONG);
        assert(info->last_seq == 1);

        auto msg = peer1->pop_message();
        assert(msg.has_value());
        assert(std::holds_alternative<sys_ping>(*msg));
        assert(std::get<sys_ping>(*msg).seq == 1);
        assert(!peer1->has_messages());

        // Неверный seq -> игнорируется
        core.handle_pong(main_role, 999, true);
        assert(core.get_peer_info(main_role)->state == state_t::WAITING_PONG);

        // Верный понг -> возврат в IDLE
        core.handle_pong(main_role, 1, true);
        info = core.get_peer_info(main_role);
        assert(info->state == state_t::IDLE);
        assert(info->ticks_in_state == 0);
        assert(info->last_seq == 1);
    }

    // Штатный понг, но актор сообщает о сбое (is_starting = false) -> мгновенный рестарт
    {
        orchestrator_core core(fatal_cb, self);
        core.add_peer(peer1, main_role);

        core.handle_ping(main_role);
        assert(peer1->pop_message().has_value()); // забираем sys_ping

        core.handle_pong(main_role, 1, false);

        auto info = core.get_peer_info(main_role);
        assert(info->state == state_t::WAITING_RESTART);
        assert(info->ticks_in_state == 0);

        auto msg = peer1->pop_message();
        assert(msg.has_value());
        assert(std::holds_alternative<sys_restart>(*msg));
    }

    // Таймаут пинга -> 1 тик ожидания -> рестарт -> sys_actor_ready -> восстановление
    {
        orchestrator_core core(fatal_cb, self);
        core.add_peer(peer1, main_role);

        // Тик 1: IDLE -> WAITING_PONG (ticks = 0, seq = 1)
        core.handle_timer();
        auto info = core.get_peer_info(main_role);
        assert(info->state == state_t::WAITING_PONG);
        assert(info->ticks_in_state == 0);
        assert(info->last_seq == 1);
        assert(peer1->pop_message().has_value()); // забираем sys_ping

        // Тик 2: 1-й тик ожидания -> ticks становится 1, рестарта ещё нет
        core.handle_timer();
        info = core.get_peer_info(main_role);
        assert(info->state == state_t::WAITING_PONG);
        assert(info->ticks_in_state == 1);
        assert(!peer1->has_messages());

        // Тик 3: таймаут -> уходит sys_restart, переход в WAITING_RESTART
        core.handle_timer();
        info = core.get_peer_info(main_role);
        assert(info->state == state_t::WAITING_RESTART);
        assert(info->ticks_in_state == 0);

        auto msg = peer1->pop_message();
        assert(msg.has_value());
        assert(std::holds_alternative<sys_restart>(*msg));

        // Актор ожил -> возврат в IDLE
        core.handle_actor_ready(main_role);
        info = core.get_peer_info(main_role);
        assert(info->state == state_t::IDLE);
        assert(info->ticks_in_state == 0);

        // Запоздалый actor_ready в состоянии WAITING_PONG игнорируется
        core.handle_ping(main_role);
        assert(peer1->pop_message().has_value());
        core.handle_actor_ready(main_role);
        assert(core.get_peer_info(main_role)->state == state_t::WAITING_PONG);
    }

    // Провал восстановления после рестарта -> вызов shutdown
    {
        fatal_called = false;

        orchestrator_core core(fatal_cb, self);
        core.add_peer(peer1, main_role);

        core.handle_restart(main_role);
        assert(peer1->pop_message().has_value()); // забираем sys_restart

        // 1-й тик ожидания рестарта -> ticks = 1, shutdown ещё не вызван
        core.handle_timer();
        auto info = core.get_peer_info(main_role);
        assert(info->state == state_t::WAITING_RESTART);
        assert(info->ticks_in_state == 1);
        assert(!fatal_called);

        // 2-й тик ожидания рестарта -> фатальный сбой
        core.handle_timer();
        assert(fatal_called);
    }

    // Проверка send_msg_by_role (доставка по роли и игнор отсутствующей роли)
    {
        orchestrator_core core(fatal_cb, self);
        core.add_peer(peer1, main_role);

        core.send_msg_by_role(missing_role, message{sys_ping{self, 42}});
        assert(!peer1->has_messages());

        core.send_msg_by_role(main_role, message{sys_ping{self, 42}});
        auto msg = peer1->pop_message();
        assert(msg.has_value());
        assert(std::holds_alternative<sys_ping>(*msg));
        assert(std::get<sys_ping>(*msg).seq == 42);
    }
}

} // namespace

int main() 
{
    test_orchestrator_core();
    std::cout << "All orchestrator_core tests passed successfully!\n";
    return 0;
}
