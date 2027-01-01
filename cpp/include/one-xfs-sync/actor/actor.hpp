#pragma once

#include "one-xfs-sync/actor/message.hpp"

#include <thread>
#include <memory>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <optional>

class actor : public std::enable_shared_from_this<actor>
{
    private:
        std::queue<message> sys_mailbox_;
        std::queue<message> mailbox_;

        std::mutex mutex_;
        std::condition_variable cv_;
        std::jthread thread_;

        bool running_ {false};

        virtual void run_loop() noexcept;
        bool is_system_message(const message& msg) const noexcept;

    protected:
        static constexpr std::size_t MAX_WORK_TICKS = 300;

        using clock = std::chrono::steady_clock;
        using time_point = clock::time_point;

        bool has_pending_message();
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