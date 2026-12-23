#pragma once

#include "one-xfs-sync/actor/actor.hpp"

#include <functional>

class orchestrator_actor : public actor 
{
    private:
        using callback_t = std::function<void(std::string_view)>;
        callback_t on_fatal_callback_;

        static constexpr auto ping_interval_ {std::chrono::seconds(5)};
        time_point next_ping_ {clock::now() + ping_interval_};

        enum class peer_state
        {
            IDLE,             // Штатная работа, пора слать пинг
            WAITING_PONG,     // Пинг отправлен, ждём ответ
            WAITING_RESTART   // Отправлен sys_restart, ждём sys_actor_ready
        };

        struct peer_info 
        {
            peer_state state {peer_state::IDLE};
            std::size_t ticks_in_state {0};
            std::size_t last_seq {0};
        };

        std::map<actor_ref_t, peer_info> actor_peers_;

        template<typename Func>
        void safe_execute(Func&& func) noexcept;
        void shutdown(std::string_view err) noexcept;

    protected:
        void on_receive(message& msg) override;
        void on_start() override;
        std::optional<time_point> next_wakeup_time() const override;
        void on_timer() override;

    public:
        orchestrator_actor() = delete;
        explicit orchestrator_actor(std::initializer_list<actor_ref_t> refs, callback_t callback);
};

class supervised_actor : public actor 
{
    private:
        void on_reset();

    protected:
        actor_ref_t orchestrator_;

        enum class state_t { RUNNING, FAILED };
        state_t state_ { state_t::RUNNING };

        virtual void on_cleanup() noexcept = 0;
        virtual void on_init() = 0;

        template <typename Func>
        void safe_execute(Func&& func) noexcept;

        bool handle_system_message(const message& msg) noexcept;

    public:
        supervised_actor() = delete;
        explicit supervised_actor(actor_ref_t orchestrator);
};

template<typename Func>
void orchestrator_actor::safe_execute(Func&& func) noexcept
{
    try
    {
        func();
    }
    catch (const std::exception& e) 
    {
        shutdown(std::string("orchestrator_actor: ") + e.what());
    }
    catch (...) 
    {
        shutdown("orchestrator_actor: unknown fatal exception in orchestrator");
    }
}

template <typename Func>
void supervised_actor::safe_execute(Func&& func) noexcept
{
    if (state_ == state_t::FAILED) return;

    auto handle_error {[this](std::string_view msg) noexcept {
        state_ = state_t::FAILED;
        on_cleanup();

        try{
            orchestrator_->send(sys_actor_failed{shared_from_this(), std::string(msg)});
        } catch (...) {}
    }};

    try
    {
        func();
    }
    catch(const std::exception& e)
    {
        handle_error(e.what());
    }
    catch(...)
    {
        handle_error("Unknown fatal exception");
    }
}