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
    try { on_fatal_callback_(std::string(err)); } catch(...) {}
}

void orchestrator_core::handle_ping(actor_role role)
{
    if (self_ == nullptr) return;

    auto peer_it {actor_peers_.find(role)};
    if (peer_it == actor_peers_.end()) return;
    auto& info = peer_it->second;

    info.state = peer_state::WAITING_PONG;
    info.ticks_in_state = 0;
    ++(info.last_seq);
    info.actor->send(message{sys_ping{self_, info.last_seq}});
}

void orchestrator_core::handle_all_ping()
{
    for (auto& actor_peer : actor_peers_)
    {
        handle_ping(actor_peer.first);
    }
}

void orchestrator_core::handle_pong(actor_role role, std::size_t seq, bool is_starting)
{
    auto peer_it {actor_peers_.find(role)};
    if (peer_it == actor_peers_.end()) return;
    auto& info = peer_it->second;

    if(seq != info.last_seq || info.state != peer_state::WAITING_PONG) return;

    if (is_starting) 
    {
        info.state = peer_state::IDLE;
        info.ticks_in_state = 0;
    } 
    else 
    {
        handle_restart(role);
    }
}

void orchestrator_core::handle_restart(actor_role role)
{
    if (self_ == nullptr) return;

    auto peer_it {actor_peers_.find(role)};
    if (peer_it == actor_peers_.end()) return;
    auto& info = peer_it->second;

    if (info.state != peer_state::WAITING_RESTART)
    {
        info.state = peer_state::WAITING_RESTART;
        info.ticks_in_state = 0;
        info.actor->send(message{sys_restart{self_}});
    }
}

void orchestrator_core::handle_actor_ready(actor_role role)
{
    auto peer_it {actor_peers_.find(role)};
    if (peer_it == actor_peers_.end()) return;
    auto& info = peer_it->second;

    if (info.state != peer_state::WAITING_RESTART) return;

    info.state = peer_state::IDLE;
    info.ticks_in_state = 0;
}

void orchestrator_core::handle_timer()
{
    if (self_ == nullptr) return;

    for (auto& [role, info] : actor_peers_)
    {
        switch (info.state)
        {
            case peer_state::IDLE:  
            {
                handle_ping(role);
                break;
            }
            case peer_state::WAITING_PONG:  
            {
                if (info.ticks_in_state >= 1)
                {
                    handle_restart(role);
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

void orchestrator_core::add_peer(actor_ref_t peer, actor_role role)
{
    if (!peer) return;
    actor_peers_.try_emplace(role, std::move(peer));
}

std::optional<orchestrator_core::peer_info> orchestrator_core::get_peer_info(actor_role role_key) const noexcept
{
    auto it {actor_peers_.find(role_key)};
    if (it == actor_peers_.end()) return std::nullopt;
    return it->second;
}

void orchestrator_core::send_msg_by_role(actor_role role, message msg) 
{
    if (auto peer {get_peer_info(role)}; peer.has_value())
    {
        peer->actor->send(std::move(msg));
    }
}