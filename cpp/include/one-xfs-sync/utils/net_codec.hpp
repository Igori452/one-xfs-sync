#pragma once

#include <cstdint>
#include <optional>
#include <vector>
#include <span>

namespace net_codec 
{
    enum class net_message_t : uint8_t
    {
        ALLOC_THREADS_REQ   = 1,
        ALLOC_THREADS_RESP  = 2,
        OK                  = 3,
        STOP_WORK           = 4
    };

    struct net_message 
    {   
        net_message_t net_message_t_;
        uint64_t session_id_;

        std::optional<uint16_t> thread_count_;
    };

    constexpr std::size_t HEADER_SIZE = sizeof(net_message_t) + sizeof(uint64_t);   // 9
    constexpr std::size_t FULL_SIZE = HEADER_SIZE + sizeof(uint16_t);               // 11

    std::optional<std::size_t> expected_frame_size(const uint8_t msg_header);
    std::optional<std::vector<uint8_t>> encode(const net_message& msg);
    std::optional<net_message> decode(std::span<const uint8_t> data);
}