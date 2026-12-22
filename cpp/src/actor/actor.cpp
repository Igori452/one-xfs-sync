#include "one-xfs-sync/actor/actor.hpp"

void actor::run_loop() 
{
    while(true)
    {
        message msg;
        {
            std::unique_lock lock(mutex_);
            cv_.wait(lock, [this] {
                return !mailbox_.empty() || !running_;
            });
            if (!running_ || mailbox_.empty()) return;
            msg = std::move(mailbox_.front());
            mailbox_.pop();
        }
        on_receive(msg);
    }
}

actor::~actor() { stop(); }

void actor::on_notify() 
{
    cv_.notify_one();
}

void actor::on_stop() 
{
    cv_.notify_all();
}

void actor::send(message msg) 
{
    {
        std::lock_guard lock(mutex_);
        if (!running_) return;
        mailbox_.push(std::move(msg));
    }
    on_notify();
}

void actor::start() 
{
    std::lock_guard lock(mutex_);
    if (running_) return;
    running_ = true;
    thread_ = std::jthread([this] { run_loop(); });
    
}

void actor::stop() 
{
    {
        std::lock_guard lock(mutex_);
        if (!running_) return;
        running_ = false;
    }
    on_stop();
    if (thread_.joinable()) 
    {
        thread_.join();
    }
}

bool actor::is_running()
{
    std::unique_lock lock(mutex_);
    return running_;
}

std::optional<message> actor::try_pop_message()
{
    std::unique_lock lock(mutex_);
    if (mailbox_.empty())
    {
        return std::nullopt;
    }

    message msg {std::move(mailbox_.front())};
    mailbox_.pop();

    return msg;
}