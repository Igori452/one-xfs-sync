#include "one-xfs-sync/utils/net_dispatcher.hpp"

net_dispatcher::net_dispatcher(net_loop_t* net_loop) noexcept : net_loop_(net_loop) {}

bool net_dispatcher::send(int fd, std::span<const uint8_t> data, bool close_after_send)
{
    if (net_loop_ == nullptr || fd < 0 || data.empty())
    {
        return false;
    }

    auto it = out_queue_.find(fd);
    if (it != out_queue_.end() && !it->second.buffer.empty())
    {
        if (it->second.close_after_send)
        {
            return false;
        }

        it->second.buffer.insert(it->second.buffer.end(), data.begin(), data.end());
        it->second.close_after_send = close_after_send;
        return true;
    }

    std::ptrdiff_t sent {net_loop_try_send(net_loop_, fd, data.data(), data.size())};
    if (sent < 0)
    {
        return false;
    }

    if (static_cast<std::size_t>(sent) < data.size())
    {
        auto data_tail = data.subspan(static_cast<std::size_t>(sent));
        if (it != out_queue_.end())
        {
            it->second.buffer.assign(data_tail.begin(), data_tail.end());
            it->second.offset = 0;
            it->second.close_after_send = close_after_send;
        }
        else 
        {
            out_queue_.try_emplace(
                fd,
                std::vector<uint8_t>(data_tail.begin(), data_tail.end()),
                std::size_t{0},
                close_after_send
            );
        }
    } 
    else if (close_after_send)
    {
        if (it != out_queue_.end())
        {
            out_queue_.erase(it);
        }
        net_loop_close_fd(net_loop_, fd);
    }
    
    return true;
}

bool net_dispatcher::on_writable(int fd)
{
    auto it = out_queue_.find(fd);
    if (net_loop_ == nullptr || fd < 0 || it == out_queue_.end())
    {
        return false;
    }

    if (it->second.buffer.empty())
    {
        return true;
    }

    auto& buf = it->second;
    std::ptrdiff_t sent = net_loop_try_send(net_loop_, fd, buf.buffer.data() + buf.offset , buf.buffer.size() - buf.offset);
    if (sent < 0)
    {
        out_queue_.erase(it);
        return false;
    }

    buf.offset += static_cast<std::size_t>(sent);
    if (buf.offset == buf.buffer.size())
    {
        bool should_close = buf.close_after_send;
        buf.buffer.clear();
        buf.offset = 0;
        buf.close_after_send = false;

        if (should_close)
        {
            out_queue_.erase(it);
            net_loop_close_fd(net_loop_, fd);
        }
    }

    return true;
}

void net_dispatcher::clear_queue(int fd)
{
    auto it = out_queue_.find(fd);
    if (net_loop_ == nullptr || fd < 0 || it == out_queue_.end())
    {
        return;
    }

    out_queue_.erase(it);
}

void net_dispatcher::clear_all_queue() 
{
    out_queue_.clear();
}

bool net_dispatcher::has_pending(int fd) const noexcept
{
    auto it = out_queue_.find(fd);
    if (net_loop_ == nullptr || fd < 0 || it == out_queue_.end())
    {
        return false;
    }

    return !it->second.buffer.empty();
}