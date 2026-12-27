#include "one-xfs-sync/actors/client_session_actor.hpp"

client_session_actor::client_context::client_context(unique_fd fd)
: client_fd(std::move(fd)) {}

void client_session_actor::handle_add_new_client(uint64_t session, unique_fd fd)
{
    if (!fd || clients_.contains(session) || fd_to_sessions_.contains(fd.get()))
    {
        return;
    }

    const int client_fd = fd.get();
    if (!net_loop_add_fd(net_loop_get(), client_fd))
    {
        return;
    }
    fd_to_sessions_.try_emplace(client_fd, session);
    clients_.try_emplace(session, std::move(fd));
}

void client_session_actor::handle_remove_client(uint64_t session)
{
    auto client_it {clients_.find(session)};
    if (client_it == clients_.end()) return;

    auto session_it {fd_to_sessions_.find(client_it->second.client_fd.get())};
    clients_.erase(client_it);
    if (session_it == fd_to_sessions_.end()) return;
    fd_to_sessions_.erase(session_it);
}

client_session_actor::client_session_actor(actor_ref_t orchestrator)
try : net_actor(std::move(orchestrator)) {}
catch (const std::invalid_argument& e)
{
    throw std::invalid_argument(std::string("client_session_actor: ") + e.what());
}
catch (const std::exception& e)
{
    throw std::runtime_error(std::string("client_session_actor: ") + e.what());
}

void client_session_actor::on_receive(message& msg)
{
    std::visit(overloaded{
        [this](msg_new_client& msg){ handle_add_new_client(msg.session, std::move(msg.client_fd)); },
        [this](msg_remove_client& msg){ handle_remove_client(msg.session); },
        [](const auto&){}
    }, msg);
}

void client_session_actor::on_cleanup() noexcept
{
    dispatcher.clear_all_queue();
    fd_to_sessions_.clear();
    clients_.clear();
}

void client_session_actor::on_init(){}

void client_session_actor::handle_net_event(net_event_t event)
{
    switch (event.event_type)
    {
        case NET_EVENT_READ:
        {

            break;
        }
        case NET_EVENT_WRITE:
        {

            break;
        }
        case NET_EVENT_DISCONNECT:
        case NET_EVENT_ERROR:
        {

            break;
        }
        default:
            break;
    }
}

void client_session_actor::add_new_client(uint64_t session, unique_fd fd)
{
    send(message{msg_new_client{session, std::move(fd)}});
}

void client_session_actor::remove_client(uint64_t session)
{
    send(message{msg_remove_client{session}});
}

client_session_actor::~client_session_actor()
{
    stop();
}