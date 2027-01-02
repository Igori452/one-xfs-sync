#pragma once

#include "one-xfs-sync/actors/orchestrator_actor.hpp"

class scanner_actor : public worker_actor
{
    private:
        using atomic_shared_bool_t = std::shared_ptr<std::atomic<bool>>;
        std::unordered_map<uint64_t, atomic_shared_bool_t> clients_;

        void scan_session_path(uint64_t session, std::string path, atomic_shared_bool_t cancel_flag);    

    protected:
        void on_receive(message& msg) override;
        void on_cleanup() noexcept override;
        void on_init() override;

    public:
        using worker_actor::worker_actor;
        ~scanner_actor();
};

class xfs_freeze_guard 
{
    private:
        unique_fd fd_;

    public:
        xfs_freeze_guard() = delete;
        explicit xfs_freeze_guard(unique_fd fd);

        xfs_freeze_guard(const xfs_freeze_guard&) = delete;
        xfs_freeze_guard& operator=(const xfs_freeze_guard&) = delete;

        ~xfs_freeze_guard() noexcept;
};