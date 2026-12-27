#include "one-xfs-sync/utils/net_framer.hpp"
#include "one-xfs-sync/epoll_manager/epoll_manager.h"

#include <array>

bool net_framer::feed(std::span<const uint8_t> data)
{
    if (has_error_)
    {
        return false;
    }

    if (data.empty())
    {
        return true;
    }

    auto parse_msgs = [this](std::span<const uint8_t> buf) -> std::size_t 
    {
        std::size_t offset {0};
        while (buf.size() - offset >= net_codec::get_header_size())
        {
            auto current_span {buf.subspan(offset)};

            auto expected_size {net_codec::expected_frame_size(current_span)};
            if (!expected_size.has_value())
            {
                has_error_ = true;
                break;
            }

            if (current_span.size() < *expected_size)
            {
                break;
            }

            auto msg {net_codec::decode(current_span.first(*expected_size))};
            if (!msg.has_value())
            {
                has_error_ = true;
                break;
            }

            offset += *expected_size;
            net_messages_.emplace(std::move(*msg));
        }
        return offset;
    };

    if (buffer_in_.empty())
    {
        std::size_t offset = parse_msgs(data);
        if (offset < data.size() && !has_error_)
        {
            buffer_in_.insert(buffer_in_.end(), data.begin() + offset, data.end());
        }
    }
    else 
    {
        buffer_in_.insert(buffer_in_.end(), data.begin(), data.end());
        std::size_t offset = parse_msgs(buffer_in_);

        if (offset > 0 && !has_error_)
        {
            buffer_in_.erase(buffer_in_.begin(), buffer_in_.begin() + offset);
        }
    }

    return !has_error_;
}

std::size_t net_framer::recv_from(int fd)
{
    constexpr std::size_t buf_size {512};
    ssize_t bytes {0};
    std::size_t sum_bytes {0};

    std::array<uint8_t, buf_size> buf;
    bool status;

    do
    {
        bytes = net_loop_try_recv(fd, buf.data(), buf.size());
        if (bytes <= 0)
        {
            break;
        }

        sum_bytes += bytes;
        status = feed(std::span<const uint8_t>{buf.data(), static_cast<std::size_t>(bytes)});
    }
    while (status && static_cast<std::size_t>(bytes) == buf_size);

    return static_cast<std::size_t>(sum_bytes);
}

std::optional<net_codec::net_message> net_framer::pop()
{
    if (net_messages_.empty())
    {
        return std::nullopt;
    }

    auto msg {net_messages_.front()};
    net_messages_.pop();
    return msg;
}

bool net_framer::has_message() const noexcept
{
    return !net_messages_.empty();
}

void net_framer::clear() noexcept
{
    has_error_ = false;
    buffer_in_.clear();
    net_messages_ = {};
}