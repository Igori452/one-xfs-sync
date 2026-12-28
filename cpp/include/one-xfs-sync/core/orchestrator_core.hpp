#pragma once

#include "one-xfs-sync/actor/actor.hpp"

#include <functional>

using callback_t = std::function<void(std::string_view)>;

class orchestrator_core 
{
    public:
        enum class peer_state
        {
            IDLE,             // Штатная работа, пора слать пинг
            WAITING_PONG,     // Пинг отправлен, ждём ответ
            WAITING_RESTART   // Отправлен sys_restart, ждём sys_actor_ready
        };
        
    private:
        struct peer_info 
        {
            actor_ref_t actor;
            peer_state state {peer_state::IDLE};
            std::size_t ticks_in_state {0};
            std::size_t last_seq {0};
        };

        std::unordered_map<actor_role, peer_info> actor_peers_;

        actor_ref_t self_;

        callback_t on_fatal_callback_;

    public:
        orchestrator_core() = delete;
        explicit orchestrator_core(callback_t callback, actor_ref_t self = nullptr);

        void add_peer(actor_ref_t peer, actor_role role);
        void set_self(actor_ref_t self) noexcept;

        void handle_ping(actor_role role);
        void handle_all_ping();
        void handle_pong(actor_role role, std::size_t seq, bool is_starting);
        void handle_restart(actor_role role);
        void handle_actor_ready(actor_role role);
        void handle_timer();

        void shutdown(std::string_view err) noexcept;

        std::optional<peer_info> get_peer_info(actor_role role_key) const noexcept;
        void send_msg_by_role(actor_role role, message msg);
};