#include "one-xfs-sync/actors/orchestrator_actor.hpp"
#include "one-xfs-sync/actor/message.hpp"

supervised_actor::supervised_actor(actor_ref_t orchestrator) : orchestrator_(std::move(orchestrator)) 
{
    if (!orchestrator_)
    {
        throw std::invalid_argument("orchestrator cannot be null");
    }
}

void supervised_actor::on_reset() 
{
    if (state_ != state_t::FAILED)
    {
        on_cleanup();
    }
    on_init();
}

bool supervised_actor::handle_system_message(const message& msg) noexcept
{
    if (const auto* ping = std::get_if<sys_ping>(&msg))
    {
        try 
        {
            orchestrator_->send(message{sys_pong{shared_from_this(), ping->seq, state_ == state_t::RUNNING }});
        }
        catch (...) {}
        return true;
    }
    else if (std::holds_alternative<sys_restart>(msg))
    {
        try
        {
            on_reset();
            state_ = state_t::RUNNING;
            orchestrator_->send(message{sys_actor_ready{shared_from_this()}});
        }
        catch(const std::exception& e)
        {
            state_ = state_t::FAILED;
            on_cleanup();
            try {
                orchestrator_->send(message{sys_actor_failed{shared_from_this(), e.what()}});
            } catch(...) {}
        }
        catch(...)
        {
            state_ = state_t::FAILED;
            on_cleanup();
            try {
                orchestrator_->send(message{sys_actor_failed{shared_from_this(), "Unknown reset error"}});
            } catch(...) {}
        }
        return true;
    }
    
    return false;
}

net_actor::net_actor(actor_ref_t orchestrator) 
:   supervised_actor(std::move(orchestrator)),
    net_loop_(net_loop_create(), &net_loop_destroy)
{
    if (!net_loop_)
    {
        throw std::runtime_error("failed to create net_loop_t");
    }
}

net_loop* net_actor::net_loop_get() const noexcept
{
    return net_loop_.get();
}

void net_actor::run_loop() noexcept
{
    try
    {
        net_event_t events[NET_EVENTS_SIZE];
        while(true)
        {   
            const int timeout {has_pending_message() ? 0 : -1};
            int evs = net_loop_wait(net_loop_.get(), events, NET_EVENTS_SIZE, timeout);
            if (evs < 0)
            {
                break;
            }

            if (!is_running()) break;
            
            std::size_t ticks {0};
            while(ticks < MAX_WORK_TICKS)
            {
                auto msg = try_pop_message();
                if (!msg || !is_running()) break;
                if (handle_system_message(*msg)) continue;

                ++ticks;
                safe_execute([this, &msg](){ on_receive(*msg); });
            }

            if (state_ == state_t::RUNNING)
            {
                safe_execute([this, &events, evs](){
                    for (int i {0}; i < evs; ++i)
                    {
                        if (!is_running() || state_ != state_t::RUNNING) break;
                        handle_net_event(events[i]);
                    }
                });
            }
        }
        on_cleanup();
    }
    catch (const std::exception& e)
    {
        state_ = state_t::FAILED;
        try { orchestrator_->send(sys_actor_failed{shared_from_this(), e.what()}); } catch (...) {}
    }
    catch (...)
    {
        state_ = state_t::FAILED;
        try { orchestrator_->send(sys_actor_failed{shared_from_this(), "Fatal infrastructure exception in net_actor"}); } catch (...) {}
    }

    on_cleanup();
}

void net_actor::on_notify() 
{
    if (net_loop_)
    {
        net_loop_wakeup(net_loop_.get());
    }
}

void net_actor::on_stop() 
{
    on_notify();
}

worker_actor::worker_actor(actor_ref_t orchestrator, thread_pool_ref_t pool)
: supervised_actor(std::move(orchestrator)), pool_(std::move(pool)) 
{
    if (!pool_)
    {
        throw std::invalid_argument("worker_actor: thread_pool cannot be null");
    }
}