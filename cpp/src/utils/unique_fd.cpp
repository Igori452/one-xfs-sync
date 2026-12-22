#include "one-xfs-sync/epoll_manager/epoll_manager.h"
#include "one-xfs-sync/utils/unique_fd.hpp"

#include <utility>

unique_fd::unique_fd(int fd) noexcept : fd_(fd) {}

unique_fd::unique_fd(unique_fd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}

unique_fd& unique_fd::operator=(unique_fd&& other) noexcept
{
    if (this != &other)
    {
        reset(std::exchange(other.fd_, -1));
    }

    return *this;
}

unique_fd::operator bool() const noexcept
{
    return fd_ >= 0;
}

int unique_fd::get() const noexcept
{
    return fd_;
}

void unique_fd::reset(int new_fd) noexcept
{
    if (fd_ >= 0) net_loop_close_fd(fd_);
    fd_ = new_fd;
}

int unique_fd::release() noexcept
{
    return std::exchange(fd_, -1);
}

unique_fd::~unique_fd() noexcept
{
    reset();
}