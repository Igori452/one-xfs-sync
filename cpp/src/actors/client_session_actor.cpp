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

    int fd {client_it->second.client_fd.get()};
    auto session_it {fd_to_sessions_.find(fd)};
    clients_.erase(client_it);
    if (session_it == fd_to_sessions_.end()) return;
    fd_to_sessions_.erase(session_it);

    dispatcher.clear_queue(fd);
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
        [this](msg_new_client& msg) { handle_add_new_client(msg.session, std::move(msg.client_fd)); },
        [this](msg_client_disconnected& msg)
        { 
            auto client_it {clients_.find(msg.session)};
            if (client_it == clients_.end()) return;

            const int fd = client_it->second.client_fd.get();
            auto stop_msg {net_codec::make_empty_msg(net_codec::net_message_t::STOP_WORK, msg.session)};
            auto encoded_msg {stop_msg ? net_codec::encode(*stop_msg) : std::nullopt};

            if (encoded_msg && dispatcher.send(fd, *encoded_msg) && dispatcher.has_pending(fd))
            {
                client_it->second.close_after_write = true;
                return;
            }

            handle_remove_client(msg.session); 
        },
        [this](msg_path_resp& msg)              
        { 
            auto client_it {clients_.find(msg.session)};
            if (client_it == clients_.end()) return;

            std::optional<net_codec::net_message> msg_answer;
            if (msg.successfull)
            {
                msg_answer = net_codec::make_empty_msg(net_codec::net_message_t::PATH_RESP_SUCCESS, msg.session);
            }
            else
            {
                msg_answer = net_codec::make_empty_msg(net_codec::net_message_t::PATH_RESP_ERROR, msg.session);
            }

            if (!msg_answer.has_value()) return;
            
            auto encoded_msg {net_codec::encode(*msg_answer)};
            if (!encoded_msg.has_value()) return;

            dispatcher.send(client_it->second.client_fd.get(), *encoded_msg);
        },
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
    auto session_it {fd_to_sessions_.find(event.fd)};
    if (session_it == fd_to_sessions_.end()) return;
    
    auto client_it {clients_.find(session_it->second)};
    if (client_it == clients_.end()) return;

    auto client_disconnected {[this, &session_it](){
        const uint64_t session = session_it->second;
        orchestrator_->send(message{msg_client_disconnected{shared_from_this(), session}});
        handle_remove_client(session);
    }};

    switch (event.event_type)
    {
        case NET_EVENT_READ:
        {
            auto& client_framer {client_it->second.framer};
            ssize_t recv_bytes {0};
            do
            {
                uint8_t buf[256];
                recv_bytes = net_loop_try_recv(event.fd, buf, sizeof(buf));
                if (recv_bytes > 0)
                {
                    if (!client_framer.feed(std::span<const uint8_t>(buf, static_cast<std::size_t>(recv_bytes))))
                    {
                        client_disconnected();
                        return;
                    }
                }
                else if (recv_bytes < 0)
                {
                    client_disconnected();
                    return;
                }
            }
            while (recv_bytes > 0);

            while(auto msg {client_framer.pop()})
            {
                switch (msg->type)
                {
                    case net_codec::net_message_t::PATH_REQ:
                    {
                        if (auto* payload {std::get_if<std::string>(&msg->payload)})
                        {
                            orchestrator_->send(message{msg_path_req{std::move(*payload), session_it->second}});
                        }
                        break;
                    }
                    case net_codec::net_message_t::STOP_WORK:
                    {
                        orchestrator_->send(message{msg_client_disconnected{shared_from_this(), session_it->second}});
                        handle_remove_client(session_it->second);
                        return;
                    }
                    default:
                        break;
                }
            }

            break;
        }
        case NET_EVENT_WRITE:
        {
            const uint64_t session = session_it->second;
            if (!dispatcher.on_writable(event.fd))
            {
                orchestrator_->send(message{msg_client_disconnected{shared_from_this(), session}});
                handle_remove_client(session);
                break;
            }

            if (client_it->second.close_after_write && !dispatcher.has_pending(event.fd))
            {
                handle_remove_client(session);
            }
            break;
        }
        case NET_EVENT_DISCONNECT:
        case NET_EVENT_ERROR:
        {
            orchestrator_->send(message{msg_client_disconnected{shared_from_this(), session_it->second}});
            handle_remove_client(session_it->second);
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
    send(message{msg_client_disconnected{shared_from_this(), session}});
}

client_session_actor::~client_session_actor()
{
    stop();
}