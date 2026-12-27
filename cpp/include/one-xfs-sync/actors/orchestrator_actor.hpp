#pragma once

#include "one-xfs-sync/actor/actor.hpp"
#include "one-xfs-sync/core/orchestrator_core.hpp"

template<typename T>
concept orchestrator_core_case = requires(T core, const actor_ref_t peer, const sys_pong& pong, const sys_actor_ready& ready, std::string_view err)
{
    { core.set_self(peer) } noexcept;
    { core.handle_all_ping() };
    { core.handle_pong(pong) };
    { core.handle_restart(peer) };
    { core.handle_actor_ready(ready) };
    { core.handle_timer() };
    { core.shutdown(err) } noexcept;
    { core.add_peer(peer) };
};

template<orchestrator_core_case Core = orchestrator_core>
class orchestrator_actor : public actor 
{
    private:
        std::chrono::milliseconds ping_interval_;
        time_point next_ping_;

        Core orchestrator_core_;

        template<typename Func>
        void safe_execute(Func&& func) noexcept;

    protected:
        void on_receive(message& msg) override;
        void on_start() override;
        std::optional<time_point> next_wakeup_time() const override;
        void on_timer() override;

    public:
        orchestrator_actor() = delete;

        template<typename... Args>
        explicit orchestrator_actor(std::chrono::milliseconds ping_interval, Args&&... args);
        
        void add_peer(actor_ref_t peer);
        ~orchestrator_actor() override;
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

class net_actor : public supervised_actor 
{
    private:
        static constexpr std::size_t NET_EVENTS_SIZE {64};
        using net_loop_ptr = std::unique_ptr<net_loop_t, decltype(&net_loop_destroy)>;

        net_loop_ptr net_loop_ {nullptr, &net_loop_destroy};

        virtual void handle_net_event(net_event_t event) = 0;

    protected:
        net_loop* net_loop_get() const noexcept;

        void run_loop() override;
        void on_notify() override;
        void on_stop() override;

    public:
        net_actor() = delete;
        net_actor(actor_ref_t orchestrator);
};

template<orchestrator_core_case Core>
template<typename... Args>
orchestrator_actor<Core>::orchestrator_actor(std::chrono::milliseconds ping_interval, Args&&... args)
try : ping_interval_(ping_interval), next_ping_(now() + ping_interval_), orchestrator_core_(std::forward<Args>(args)...) {}
catch (const std::invalid_argument& e)
{
    throw std::invalid_argument(std::string("orchestrator_actor: ") + e.what());
}
catch (const std::exception& e)
{
    throw std::runtime_error(std::string("orchestrator_actor: ") + e.what());
}

template<orchestrator_core_case Core>
template<typename Func>
void orchestrator_actor<Core>::safe_execute(Func&& func) noexcept
{
    try
    {
        func();
    }
    catch (const std::exception& e) 
    {
        orchestrator_core_.shutdown(std::string("orchestrator_actor: ") + e.what());
    }
    catch (...) 
    {
        orchestrator_core_.shutdown("orchestrator_actor: unknown fatal exception in orchestrator");
    }
}

template<orchestrator_core_case Core>
void orchestrator_actor<Core>::on_receive(message& msg) 
{
    safe_execute([this, &msg](){
        std::visit(overloaded{
            [this](sys_pong& msg)           { orchestrator_core_.handle_pong(msg); },
            [this](sys_actor_ready& msg)    { orchestrator_core_.handle_actor_ready(msg); },
            [this](sys_actor_failed& msg)   { orchestrator_core_.handle_restart(msg.sender); },
            [this](sys_add_peer& msg)       { orchestrator_core_.add_peer(msg.new_peer); },
            [this](msg_connection_actor_session_ready& msg) { /*TODO*/ },
            [](const auto&) {}
        }, msg);
    });
}

template<orchestrator_core_case Core>
void orchestrator_actor<Core>::on_start()
{
    safe_execute([this](){
        orchestrator_core_.set_self(shared_from_this());
        orchestrator_core_.handle_all_ping();
        next_ping_ = now() + ping_interval_;
    });
}

template<orchestrator_core_case Core>
std::optional<actor::time_point> orchestrator_actor<Core>::next_wakeup_time() const 
{
    return next_ping_;
}

template<orchestrator_core_case Core>
void orchestrator_actor<Core>::on_timer()
{
    safe_execute([this](){
        orchestrator_core_.handle_timer();
        next_ping_ = now() + ping_interval_;
    });
}

template<orchestrator_core_case Core>
void orchestrator_actor<Core>::add_peer(actor_ref_t peer)
{
    if (!peer) return;
    if (!is_running())
    {
        orchestrator_core_.add_peer(std::move(peer));
        return;
    }

    send(message{sys_add_peer{std::move(peer)}});
}

template<orchestrator_core_case Core>
orchestrator_actor<Core>::~orchestrator_actor() { stop(); }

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