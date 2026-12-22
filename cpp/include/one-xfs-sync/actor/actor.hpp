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
        virtual void run_loop();

        std::queue<message> mailbox_;
        std::mutex mutex_;
        std::condition_variable cv_;
        std::jthread thread_;

        bool running_ {false};

    protected:
        bool is_running();
        std::optional<message> try_pop_message();

        virtual void on_receive(const message& msg) = 0;
        virtual void on_notify();
        virtual void on_stop();

    public:
        actor() = default;
        virtual ~actor();

        void send(message msg_);
        void start();
        void stop();
};