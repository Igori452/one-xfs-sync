#include "one-xfs-sync/actor/actor.hpp"

void actor::run_loop() 
{
    on_start();

    std::unique_lock lock(mutex_);
    auto cond_wait {[this](){ return !mailbox_.empty() || !running_; }};

    while(true)
    {
        auto wakeup {next_wakeup_time()};

        if (wakeup.has_value())
        {
            cv_.wait_until(lock, *wakeup, cond_wait);
        }
        else 
        {
            cv_.wait(lock, cond_wait);
        }

        if (!running_) return;

        while(!mailbox_.empty())
        {
            message msg {std::move(mailbox_.front())};
            mailbox_.pop();
        
            lock.unlock();
            on_receive(msg);
            lock.lock();
        }

        if (auto current_wakeup {next_wakeup_time()}; current_wakeup.has_value() && now() >= *current_wakeup)
        {
            lock.unlock();
            on_timer();
            lock.lock();
        }
    }
}

actor::~actor() { stop(); }

void actor::on_notify() 
{
    cv_.notify_one();
}

void actor::on_start() {}

void actor::on_stop() 
{
    cv_.notify_all();
}

std::optional<actor::time_point> actor::next_wakeup_time() const
{
    return std::nullopt;
}

void actor::on_timer() {}

actor::time_point actor::now() const { return clock::now(); }

void actor::send(message msg) 
{
    {
        std::lock_guard lock(mutex_);
        mailbox_.push(std::move(msg));
    }
    on_notify();
}

void actor::start() 
{
    bool has_pending = false;
    {
        std::lock_guard lock(mutex_);
        if (running_) return;
        running_ = true;
        has_pending = !mailbox_.empty();
        thread_ = std::jthread([this] { run_loop(); });
    }
    if (has_pending)
    {
        on_notify();
    }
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