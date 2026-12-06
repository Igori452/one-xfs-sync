#include "one-xfs-sync/utils/net_framer.hpp"

bool net_framer::feed(std::span<const uint8_t> data)
{
    if (data.empty())
    {
        return !net_messages_.empty();
    }

    auto parse_msgs = [this](std::span<const uint8_t> buf) -> std::size_t {
 
        std::size_t offset {0};
        while (offset < buf.size())
        {
            auto expected_size = net_codec::expected_frame_size(buf[offset]);
            if (!expected_size.has_value() || *expected_size > buf.size() - offset)
            {
                break;
            }

            auto msg {net_codec::decode(buf.subspan(offset, *expected_size))};
            if (!msg.has_value())
            {
                break;
            }

            net_messages_.emplace(std::move(*msg));
            offset += *expected_size;
        }
        return offset;
    };

    if (buffer_in_.empty())
    {
        std::size_t offset = parse_msgs(data);
        if (offset < data.size())
        {
            buffer_in_.insert(buffer_in_.end(), data.begin() + offset, data.end());
        }
    }
    else 
    {
        buffer_in_.insert(buffer_in_.end(), data.begin(), data.end());
        std::size_t offset = parse_msgs(buffer_in_);

        if (offset > 0)
        {
            buffer_in_.erase(buffer_in_.begin(), buffer_in_.begin() + offset);
        }
    }

    return !net_messages_.empty();
}

bool net_framer::recv_from(int fd)
{

}

std::optional<net_codec::net_message> pop()
{

}

bool has_message() noexcept
{

}

void clear() noexcept
{

}