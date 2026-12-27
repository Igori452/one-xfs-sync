#include "one-xfs-sync/actors/client_session_actor.hpp"

client_session_actor::client_session_actor(actor_ref_t orchestrator)
{

}

void client_session_actor::on_receive(message& msg)
{

}

void client_session_actor::on_cleanup() noexcept
{

}

void client_session_actor::on_init()
{

}

void client_session_actor::handle_net_event(net_event_t event)
{

}

void client_session_actor::add_new_client()
{

}

client_session_actor::~client_session_actor()
{
    stop();
}