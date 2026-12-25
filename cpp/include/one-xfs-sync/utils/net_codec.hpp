#pragma once

#include <cstdint>
#include <optional>
#include <vector>
#include <variant>
#include <string>
#include <span>

class net_codec 
{
    public:
        enum class net_message_t : uint8_t
        {
            ALLOC_THREADS_REQ   = 1,
            ALLOC_THREADS_RESP  = 2,
            OK                  = 3,
            STOP_WORK           = 4,
            REGISTER_WORKER     = 5,
            PATH_REQ            = 6,
        };

        using payload_t = std::variant<std::monostate, uint16_t, std::string>;
        
        struct net_message 
        {
            net_message_t type;
            uint64_t session_id;
            uint16_t payload_size;
            payload_t payload;
        };

    private:
        static constexpr std::size_t HEADER_SIZE = sizeof(net_message_t) + sizeof(uint64_t) + sizeof(uint16_t); // 11 байт
        static constexpr std::size_t MAX_PATH_LEN = 4096;

        static net_message make_net_message(net_message_t type_, uint64_t session_id_, payload_t payload_);

    public:
        net_codec() = delete;

        static std::optional<net_message> make_empty_msg(net_message_t type, uint64_t session_id);
        static std::optional<net_message> make_threads_msg(net_message_t type, uint64_t session_id, uint16_t thread_count);
        static std::optional<net_message> make_path_req(uint64_t session_id, std::string path);

        static std::optional<std::vector<uint8_t>> encode(const net_message& msg);
        static std::optional<net_message> decode(std::span<const uint8_t> data);
};