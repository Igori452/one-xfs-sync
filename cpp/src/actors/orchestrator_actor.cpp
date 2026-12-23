#include "one-xfs-sync/actors/orchestrator_actor.hpp"
#include "one-xfs-sync/actor/message.hpp"

orchestrator_actor::orchestrator_actor(std::initializer_list<actor_ref_t> refs, callback_t callback) 
    : on_fatal_callback_(std::move(callback))
{
    if (on_fatal_callback_ == nullptr)
    {
        throw std::invalid_argument("orchestrator_actor: callback function cannot be empty");
    }

    if (refs.size() == 0) 
    {
        throw std::invalid_argument("orchestrator_actor: peer list cannot be empty");
    }
    
    for (const auto& ref : refs)
    {
        if (!ref) 
        {
            throw std::invalid_argument("orchestrator_actor: peer actor reference cannot be null");
        }
        actor_peers_.try_emplace(ref);
    }
}

void orchestrator_actor::shutdown(std::string_view err) noexcept
{
    try { stop(); } catch(...) {}
    try { on_fatal_callback_(std::string(err)); } catch(...) {}
}

void orchestrator_actor::on_receive(message& msg) 
{
    safe_execute([this, &msg](){
        std::visit(overloaded{
            [this](sys_pong& msg)
            {
                auto peer_it {actor_peers_.find(msg.sender)};
                if (peer_it == actor_peers_.end()) return;
                auto& info = peer_it->second;

                if(msg.seq != info.last_seq || info.state != peer_state::WAITING_PONG) return;

                if (msg.is_starting) 
                {
                    info.state = peer_state::IDLE;
                    info.ticks_in_state = 0;
                } 
                else 
                {
                    info.state = peer_state::WAITING_RESTART;
                    info.ticks_in_state = 0;
                    msg.sender->send(message{sys_restart{shared_from_this()}});
                }
            },
            [this](sys_actor_ready& msg)
            {
                auto peer_it {actor_peers_.find(msg.sender)};
                if (peer_it == actor_peers_.end()) return;
                auto& info = peer_it->second;

                info.state = peer_state::IDLE;
                info.ticks_in_state = 0;
            },
            [this](sys_actor_failed& msg)
            {
                auto peer_it {actor_peers_.find(msg.sender)};
                if (peer_it == actor_peers_.end()) return;
                auto& info = peer_it->second;

                if (info.state != peer_state::WAITING_RESTART)
                {
                    info.state = peer_state::WAITING_RESTART;
                    info.ticks_in_state = 0;
                    msg.sender->send(message{sys_restart{shared_from_this()}});
                }
            },
            [this](msg_connection_actor_session_ready& msg)
            {
                // TODO
            },
            [](const auto&) {}
        }, msg);
    });
}

void orchestrator_actor::on_start()
{
    safe_execute([this](){
        for (auto& actor_peer : actor_peers_)
        {
            actor_peer.second.state = peer_state::WAITING_PONG;
            actor_peer.second.ticks_in_state = 0;
            ++(actor_peer.second.last_seq);
            actor_peer.first->send(message{sys_ping{shared_from_this(), actor_peer.second.last_seq}});
        }
        next_ping_ = clock::now() + ping_interval_;
    });
}

std::optional<orchestrator_actor::time_point> orchestrator_actor::next_wakeup_time() const 
{
    return next_ping_;
}

void orchestrator_actor::on_timer()
{
    safe_execute([this](){
        for (auto& [peer, info] : actor_peers_)
        {
            switch (info.state)
            {
                case peer_state::IDLE:  
                {
                    info.state = peer_state::WAITING_PONG;
                    info.ticks_in_state = 0;
                    ++(info.last_seq);
                    peer->send(message{sys_ping{shared_from_this(), info.last_seq}});
                    break;
                }
                case peer_state::WAITING_PONG:  
                {
                    if (info.ticks_in_state >= 1)
                    {
                        info.state = peer_state::WAITING_RESTART;
                        info.ticks_in_state = 0;
                        peer->send(message{sys_restart{shared_from_this()}});
                    }
                    else 
                    {
                        ++(info.ticks_in_state);
                    }
                    break;
                }
                case peer_state::WAITING_RESTART:  
                {
                    if (info.ticks_in_state >= 1)
                    {
                        shutdown("orchestrator_actor: peer actor failed to recover after restart");
                        return;
                    }
                    ++(info.ticks_in_state);
                    break;
                }
                default:
                    break;
            }
        }

        next_ping_ = clock::now() + ping_interval_;
    });
}

supervised_actor::supervised_actor(actor_ref_t orchestrator) : orchestrator_(std::move(orchestrator)) 
{
    if (!orchestrator_)
    {
        throw std::invalid_argument("orchestrator cannot be null");
    }
}

void supervised_actor::on_reset() 
{
    on_cleanup();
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