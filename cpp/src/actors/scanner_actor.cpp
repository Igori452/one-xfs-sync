#include "one-xfs-sync/actors/scanner_actor.hpp"
#include "one-xfs-sync/xfs_utils/xfs_utils.h"

void scanner_actor::scan_session_path(uint64_t session, std::string path, atomic_shared_bool_t cancel_flag)
{
    if (cancel_flag->load(std::memory_order_acquire)) return;

    /* TODO */
}

void scanner_actor::on_receive(message& msg)
{
    std::visit(overloaded{
        [this](msg_path_req& msg)
        {
            auto cancel_flag {std::make_shared<std::atomic<bool>>(false)};
            clients_[msg.session] = cancel_flag;

            run_async([this, session = msg.session, path = std::move(msg.path), flag = std::move(cancel_flag)]()
            { 
                scan_session_path(session, std::move(path), std::move(flag));
            });
        },
        [this](msg_client_disconnected& msg)
        {
            auto it {clients_.find(msg.session)};
            if (it == clients_.end()) return;

            it->second->store(true, std::memory_order_release);
            clients_.erase(it);
        },
        [this](msg_scan_session_done& msg)
        {
            clients_.erase(msg.session);
        },
        [](const auto&){}
    }, msg);
}

void scanner_actor::on_cleanup() noexcept
{
    for (auto& [session, flag] : clients_)
    {
        if (flag) flag->store(false, std::memory_order_release);
    }
    clients_.clear();
}

void scanner_actor::on_init() {}

scanner_actor::~scanner_actor() { stop(); }

xfs_freeze_guard::xfs_freeze_guard(unique_fd fd)
: fd_(std::move(fd)) 
{
    if (fd_.get() < 0)
    {
        throw std::invalid_argument("xfs_freeze_guard: invalid mount_fd");
    }

    int rc {xfs_freeze_fs(fd_.get())};
    if (rc < 0)
    {
        throw std::system_error(-rc, std::generic_category(), "xfs_freeze_fs failed");
    }
}

xfs_freeze_guard::~xfs_freeze_guard() noexcept
{
    xfs_thaw_fs(fd_.get());
}