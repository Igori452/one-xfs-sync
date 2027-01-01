#include "one-xfs-sync/actor/actor.hpp"

void actor::run_loop() noexcept
{
    try
    {
        on_start();

        std::unique_lock lock(mutex_);
        auto cond_wait {[this](){ return !sys_mailbox_.empty() || !mailbox_.empty() || !running_; }};

        auto on_receive_msg {[this, &lock](std::queue<message>& q_msgs){
            message msg {std::move(q_msgs.front())};
            q_msgs.pop();
        
            lock.unlock();
            on_receive(msg);
            lock.lock();
        }};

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

            while(!sys_mailbox_.empty())
            {
                on_receive_msg(sys_mailbox_);
            }

            std::size_t ticks {0};
            while(!mailbox_.empty() && MAX_WORK_TICKS > ticks++)
            {
                on_receive_msg(mailbox_);
            }

            if (auto current_wakeup {next_wakeup_time()}; current_wakeup.has_value() && now() >= *current_wakeup)
            {
                lock.unlock();
                on_timer();
                lock.lock();
            }
        }
    }
    catch(...) {}
}

bool actor::is_system_message(const message& msg) const noexcept
{
    return std::holds_alternative<sys_ping>(msg) ||
           std::holds_alternative<sys_restart>(msg) ||
           std::holds_alternative<sys_worker_failed>(msg) ||
           std::holds_alternative<sys_add_peer>(msg) ||
           std::holds_alternative<sys_pong>(msg) ||
           std::holds_alternative<sys_actor_ready>(msg) ||
           std::holds_alternative<sys_actor_failed>(msg);
}

bool actor::has_pending_message()
{
    std::lock_guard lock(mutex_);
    return !sys_mailbox_.empty() || !mailbox_.empty();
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
        
        if (is_system_message(msg)) 
        {
            sys_mailbox_.push(std::move(msg));
        }
        else
        {
            mailbox_.push(std::move(msg));
        }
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
        has_pending = !sys_mailbox_.empty() || !mailbox_.empty();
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
    if (sys_mailbox_.empty() && mailbox_.empty())
    {
        return std::nullopt;
    }

    message msg;
    if (!sys_mailbox_.empty())
    {
        msg = std::move(sys_mailbox_.front());
        sys_mailbox_.pop();
    }
    else 
    {
        msg = std::move(mailbox_.front());
        mailbox_.pop();
    }

    return msg;
}