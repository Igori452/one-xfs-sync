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