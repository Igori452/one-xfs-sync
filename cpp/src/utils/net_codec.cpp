#include "one-xfs-sync/utils/net_codec.hpp"
#include "one-xfs-sync/utils/net_endian.h"

#include <cstring>

std::optional<std::size_t> net_codec::expected_frame_size(const uint8_t msg_header) 
{
    const net_message_t header = static_cast<net_message_t>(msg_header);

    switch (header) {
        case net_message_t::ALLOC_THREADS_REQ:
        case net_message_t::ALLOC_THREADS_RESP:
            return FULL_SIZE;
        case net_message_t::OK:
        case net_message_t::STOP_WORK:
        case net_message_t::REGISTER_WORKER:
            return HEADER_SIZE;
        default:
            return std::nullopt;
    }
}

std::optional<std::vector<uint8_t>> net_codec::encode(const net_message& msg)
{
    std::optional<std::size_t> expected_size {expected_frame_size(static_cast<const uint8_t>(msg.net_message_t_))};
    if (!expected_size.has_value() || (*expected_size == FULL_SIZE && !msg.thread_count_.has_value())) 
    {
        return std::nullopt;
    }

    std::vector<uint8_t> encoded_msg(*expected_size);
    encoded_msg[0] = static_cast<uint8_t>(msg.net_message_t_);
    std::size_t bias = sizeof(msg.net_message_t_);

    const uint64_t net_session_id = net_htonll(msg.session_id_);
    std::memcpy(encoded_msg.data() + bias, &net_session_id, sizeof(net_session_id));
    bias += sizeof(net_session_id);

    if (*expected_size == FULL_SIZE)
    {
        const uint16_t net_thread_count = net_htons(*(msg.thread_count_));
        std::memcpy(encoded_msg.data() + bias, &net_thread_count, sizeof(net_thread_count));
    }

    return encoded_msg;
}

std::optional<net_codec::net_message> net_codec::decode(std::span<const uint8_t> data)
{
    if (data.empty())
    {
        return std::nullopt;
    }

    const auto expected_size = expected_frame_size(data[0]);
    if (!expected_size.has_value() || *expected_size != data.size())
    {
        return std::nullopt;
    }

    net_message msg {};
    msg.net_message_t_ = static_cast<net_message_t>(data[0]);
    std::size_t bias = sizeof(net_message_t);

    uint64_t session_id_tmp {0};
    std::memcpy(&session_id_tmp, data.data() + bias, sizeof(session_id_tmp));
    msg.session_id_ = net_ntohll(session_id_tmp);
    bias += sizeof(msg.session_id_);

    if (*expected_size == FULL_SIZE)
    {
        uint16_t thread_count_tmp {0};
        std::memcpy(&thread_count_tmp, data.data() + bias, sizeof(thread_count_tmp));
        msg.thread_count_ = net_ntohs(thread_count_tmp);
    }
    else 
    {
        msg.thread_count_ = std::nullopt;
    }

    return msg;
}