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
            PATH_RESP_ERROR     = 7,
            PATH_RESP_SUCCESS   = 8,
        };

        using payload_t = std::variant<std::monostate, uint16_t, std::string>;
        
        struct net_message 
        {
            net_message_t type;
            uint64_t session_id;
            uint16_t payload_size {0};
            payload_t payload {std::monostate{}};
        };

    private:
        static constexpr std::size_t HEADER_SIZE = sizeof(net_message_t) + sizeof(uint64_t) + sizeof(uint16_t); // 11 байт
        static constexpr std::size_t MAX_PATH_LEN = 4096;

        static std::optional<uint16_t> get_payload_size(net_message_t type_, const payload_t& payload_);
        static std::optional<net_message> make_net_message(net_message_t type_, uint64_t session_id_, payload_t payload_);
        static bool is_valid_payload_size(net_message_t type, uint16_t payload_size);

    public:
        net_codec() = delete;

        static std::optional<net_message> make_empty_msg(net_message_t type, uint64_t session_id);
        static std::optional<net_message> make_threads_msg(net_message_t type, uint64_t session_id, uint16_t thread_count);
        static std::optional<net_message> make_path_req(uint64_t session_id, std::string_view path);

        static std::optional<std::vector<uint8_t>> encode(const net_message& msg);
        static std::optional<net_message> decode(std::span<const uint8_t> data);
        static std::optional<std::size_t> get_full_msg_size(const net_message& msg);
        static std::optional<std::size_t> expected_frame_size(std::span<const uint8_t> data);
        static constexpr std::size_t get_header_size() noexcept;
};

constexpr std::size_t net_codec::get_header_size() noexcept
{
    return HEADER_SIZE;
}