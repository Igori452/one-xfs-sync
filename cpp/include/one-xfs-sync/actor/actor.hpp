#pragma once

#include "one-xfs-sync/actor/message.hpp"
#include "one-xfs-sync/epoll_manager/epoll_manager.h"

#include <thread>
#include <memory>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <optional>

class actor : public std::enable_shared_from_this<actor>
{
    private:
        virtual void run_loop();

        std::queue<message> mailbox_;
        std::mutex mutex_;
        std::condition_variable cv_;
        std::jthread thread_;

        bool running_ {false};

    protected:
        using clock = std::chrono::steady_clock;
        using time_point = clock::time_point;

        bool is_running();
        std::optional<message> try_pop_message();

        virtual void on_receive(message& msg) = 0;
        virtual void on_notify();
        virtual void on_start();
        virtual void on_stop();

        virtual std::optional<time_point> next_wakeup_time() const;
        virtual void on_timer();
        virtual time_point now() const;

    public:
        actor() = default;
        virtual ~actor();

        void send(message msg_);
        void start();
        void stop();
};