#include "one-xfs-sync/utils/net_codec.hpp"
#include "one-xfs-sync/utils/net_endian.h"

net_codec::net_message net_codec::make_net_message(net_codec::net_message_t type_, uint64_t session_id_, payload_t payload_)
{
    
}

std::optional<net_codec::net_message> net_codec::make_empty_msg(net_codec::net_message_t type, uint64_t session_id)
{

}

std::optional<net_codec::net_message> net_codec::make_threads_msg(net_codec::net_message_t type, uint64_t session_id, uint16_t thread_count)
{

}

std::optional<net_codec::net_message> net_codec::make_path_req(uint64_t session_id, std::string path)
{

}

std::optional<std::vector<uint8_t>> net_codec::encode(const net_codec::net_message& msg)
{

}

std::optional<net_codec::net_message> net_codec::decode(std::span<const uint8_t> data)
{

}