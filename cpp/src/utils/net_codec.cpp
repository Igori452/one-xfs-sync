#include "one-xfs-sync/utils/net_codec.hpp"
#include "one-xfs-sync/utils/net_endian.h"

#include <cstring>

std::optional<std::size_t> net_codec::expected_frame_size(const uint8_t msg_header) 
{
    const net_codec::net_message_t header = static_cast<net_codec::net_message_t>(msg_header);

    switch (header) {
        case net_message_t::ALLOC_THREADS_REQ:
        case net_message_t::ALLOC_THREADS_RESP:
            return FULL_SIZE;
        case net_message_t::OK:
        case net_message_t::STOP_WORK:
            return HEADER_SIZE;
        default:
            return std::nullopt;
    }
}

std::optional<std::vector<uint8_t>> net_codec::encode(const net_message& msg)
{
    std::optional<std::size_t> expected_size {net_codec::expected_frame_size(static_cast<const uint8_t>(msg.net_message_t_))};
    if (!expected_size.has_value() || (*expected_size == FULL_SIZE && !msg.thread_count_.has_value())) 
    {
        return std::nullopt;
    }

    std::vector<uint8_t> encoded_msg(*expected_size);
    encoded_msg[0] = static_cast<uint8_t>(msg.net_message_t_);
    std::size_t bias = 1;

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

}