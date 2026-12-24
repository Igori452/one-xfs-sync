#include "one-xfs-sync/core/orchestrator_core.hpp"

orchestrator_core::orchestrator_core(callback_t callback, actor_ref_t self)
:   self_(std::move(self)), on_fatal_callback_(std::move(callback))
{
    if (on_fatal_callback_ == nullptr)
    {
        throw std::invalid_argument("callback function cannot be empty");
    }
}

void orchestrator_core::set_self(actor_ref_t self) noexcept { self_ = std::move(self); }

void orchestrator_core::shutdown(std::string_view err) noexcept
{
    if (self_ == nullptr) return;

    try { self_->stop(); } catch(...) {}
    try { on_fatal_callback_(std::string(err)); } catch(...) {}
}

void orchestrator_core::handle_ping(actor_ref_t peer)
{
    if (self_ == nullptr) return;

    auto peer_it {actor_peers_.find(peer)};
    if (peer_it == actor_peers_.end()) return;
    auto& info = peer_it->second;

    info.state = peer_state::WAITING_PONG;
    info.ticks_in_state = 0;
    ++(info.last_seq);
    peer->send(message{sys_ping{self_, info.last_seq}});
}

void orchestrator_core::handle_all_ping()
{
    for (auto& actor_peer : actor_peers_)
    {
        handle_ping(actor_peer.first);
    }
}

void orchestrator_core::handle_pong(const sys_pong& msg)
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
        handle_restart(msg.sender);
    }
}

void orchestrator_core::handle_restart(const actor_ref_t& peer)
{
    if (self_ == nullptr) return;

    auto peer_it {actor_peers_.find(peer)};
    if (peer_it == actor_peers_.end()) return;
    auto& info = peer_it->second;

    if (info.state != peer_state::WAITING_RESTART)
    {
        info.state = peer_state::WAITING_RESTART;
        info.ticks_in_state = 0;
        peer->send(message{sys_restart{self_}});
    }
}

void orchestrator_core::handle_actor_ready(const sys_actor_ready& msg)
{
    auto peer_it {actor_peers_.find(msg.sender)};
    if (peer_it == actor_peers_.end()) return;
    auto& info = peer_it->second;

    if (info.state != peer_state::WAITING_RESTART) return;

    info.state = peer_state::IDLE;
    info.ticks_in_state = 0;
}

void orchestrator_core::handle_timer()
{
    if (self_ == nullptr) return;

    for (auto& [peer, info] : actor_peers_)
    {
        switch (info.state)
        {
            case peer_state::IDLE:  
            {
                handle_ping(peer);
                break;
            }
            case peer_state::WAITING_PONG:  
            {
                if (info.ticks_in_state >= 1)
                {
                    handle_restart(peer);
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
}

void orchestrator_core::add_peer(actor_ref_t peer)
{
    if (!peer) return;
    actor_peers_.try_emplace(std::move(peer));
}

std::optional<orchestrator_core::peer_info> orchestrator_core::get_peer_info(actor_ref_t actor_key) const noexcept
{
    auto actor_peer_it {actor_peers_.find(actor_key)};
    if (actor_peer_it == actor_peers_.end()) return std::nullopt;
    return actor_peer_it->second;
}