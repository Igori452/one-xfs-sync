#include "one-xfs-sync/utils/net_codec.hpp"
#include "one-xfs-sync/utils/net_endian.h"

#include <cstring>

std::optional<uint16_t> net_codec::get_payload_size(net_codec::net_message_t type_, const payload_t& payload_)
{
    uint16_t payload_size {0};
    switch (type_)
    {
        case net_codec::net_message_t::OK:
        case net_codec::net_message_t::REGISTER_WORKER:
        case net_codec::net_message_t::STOP_WORK:
        {
            if (!std::holds_alternative<std::monostate>(payload_)) 
            {
                return std::nullopt;
            }
            break;
        }
        case net_codec::net_message_t::ALLOC_THREADS_REQ:
        case net_codec::net_message_t::ALLOC_THREADS_RESP:
        {
            if (auto* payload {std::get_if<uint16_t>(&payload_)}) 
            {
                payload_size = sizeof(*payload);
            }
            else 
            {
                return std::nullopt;
            }
            break;
        }
        case net_codec::net_message_t::PATH_REQ:
        {
            if (auto* payload {std::get_if<std::string>(&payload_)}) 
            {
                if (payload->size() > MAX_PATH_LEN)
                {
                    return std::nullopt;
                }
                payload_size = static_cast<uint16_t>(payload->size());
            }
            else 
            {
                return std::nullopt;
            }
            break;
        }
        default:
            return std::nullopt;
    }

    return payload_size;
}

std::optional<net_codec::net_message> net_codec::make_net_message(net_codec::net_message_t type_, uint64_t session_id_, payload_t payload_)
{
    auto payload_size {get_payload_size(type_, payload_)};
    if (!payload_size.has_value()) return std::nullopt;

    return net_message{type_, session_id_, *payload_size, std::move(payload_)};
}

std::optional<net_codec::net_message> net_codec::make_empty_msg(net_codec::net_message_t type, uint64_t session_id)
{
    return make_net_message(type, session_id, std::monostate{});
}

std::optional<net_codec::net_message> net_codec::make_threads_msg(net_codec::net_message_t type, uint64_t session_id, uint16_t thread_count)
{
    return make_net_message(type, session_id, thread_count);
}

std::optional<net_codec::net_message> net_codec::make_path_req(uint64_t session_id, std::string_view path)
{
    return make_net_message(net_message_t::PATH_REQ, session_id, std::string(path));
}

std::optional<std::vector<uint8_t>> net_codec::encode(const net_codec::net_message& msg)
{
    if (auto payload_size {get_payload_size(msg.type, msg.payload)}; 
        !(payload_size.has_value() && payload_size == msg.payload_size))
    {
        return std::nullopt;
    }

    std::vector<uint8_t> bytes(msg.payload_size + HEADER_SIZE);
    
    std::size_t offset {0};
    std::memcpy(bytes.data() + offset, &msg.type, sizeof(msg.type));
    offset += sizeof(msg.type);

    uint64_t s_id {net_htonll(msg.session_id)};
    std::memcpy(bytes.data() + offset, &s_id, sizeof(msg.session_id));
    offset += sizeof(msg.session_id);

    uint16_t p_s {net_htons(msg.payload_size)};
    std::memcpy(bytes.data() + offset, &p_s, sizeof(msg.payload_size));
    offset += sizeof(msg.payload_size);

    if (msg.payload_size != 0)
    {
        if (auto* payload {std::get_if<uint16_t>(&msg.payload)})
        {
            uint16_t threads {net_htons(*payload)};
            std::memcpy(bytes.data() + offset, &threads, sizeof(threads));
        }
        else if (auto* payload {std::get_if<std::string>(&msg.payload)})
        {
            std::memcpy(bytes.data() + offset, payload->data(), payload->size());
        }
        else 
        {
            return std::nullopt;
        }
    }

    return bytes;
}

std::optional<net_codec::net_message> net_codec::decode(std::span<const uint8_t> data)
{
    if (data.size() < HEADER_SIZE)
    {
        return std::nullopt;
    }

    std::size_t offset {0};

    net_message msg {};
    std::memcpy(&(msg.type), data.data() + offset, sizeof(msg.type));
    offset += sizeof(msg.type);

    uint64_t session_id {0};
    std::memcpy(&session_id, data.data() + offset, sizeof(msg.session_id));
    msg.session_id = net_ntohll(session_id);
    offset += sizeof(msg.session_id);

    uint16_t payload_size {0};
    std::memcpy(&payload_size, data.data() + offset, sizeof(msg.payload_size));
    msg.payload_size = net_ntohs(payload_size);
    offset += sizeof(msg.payload_size);

    if (msg.payload_size > data.size() - HEADER_SIZE || msg.payload_size > MAX_PATH_LEN)
    {
        return std::nullopt;
    }

    switch (msg.type)
    {
        case net_codec::net_message_t::OK:
        case net_codec::net_message_t::STOP_WORK:
        case net_codec::net_message_t::REGISTER_WORKER:
        {
            if (msg.payload_size > 0) return std::nullopt;
            msg.payload = std::monostate{};
            break;
        }
        case net_codec::net_message_t::ALLOC_THREADS_REQ:
        case net_codec::net_message_t::ALLOC_THREADS_RESP:
        {
            if (msg.payload_size != sizeof(uint16_t)) return std::nullopt;
            uint16_t threads_count {0};
            std::memcpy(&threads_count, data.data() + offset, sizeof(threads_count));
            msg.payload = net_ntohs(threads_count);

            break;
        }
        case net_codec::net_message_t::PATH_REQ:
        {
            auto path_subspan {data.subspan(offset, msg.payload_size)};
            msg.payload = std::string(path_subspan.begin(), path_subspan.end());
            break;
        }
        default:
            return std::nullopt;
    }

    return msg;
}

std::optional<std::size_t> net_codec::get_full_msg_size(const net_codec::net_message& msg)
{
    auto payload_size {get_payload_size(msg.type, msg.payload)};

    if (!payload_size.has_value() || *payload_size != msg.payload_size)
    {
        return std::nullopt;
    }

    return msg.payload_size + HEADER_SIZE;
}

std::size_t net_codec::get_header_size() noexcept
{
    return HEADER_SIZE;
}