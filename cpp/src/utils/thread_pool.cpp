#include "one-xfs-sync/utils/thread_pool.hpp"

unique_task::operator bool() const noexcept { return static_cast<bool>(ptr_); }

void unique_task::operator()() { if (ptr_) ptr_->invoke(); }

thread_pool::thread_pool(std::size_t thread_count)
{
    if (thread_count == 0)
    {
        throw std::invalid_argument("thread_pool: thread_count must be > 0");
    }

    queues_.reserve(thread_count);
    workers_.reserve(thread_count);

    for (std::size_t i = 0; i < thread_count; ++i)
    {
        queues_.emplace_back(std::make_unique<worker_queue>());
    }

    for (std::size_t i = 0; i < thread_count; ++i)
    {
        workers_.emplace_back([this, i](){ worker_loop(i); });
    }
}

void thread_pool::worker_loop(std::size_t idx)
{
    auto& q {*queues_[idx]};
    while (true)
    {
        unique_task task;
        {
            std::unique_lock lock(q.mutex);
            q.cv.wait(lock, [&q](){ return q.stopping || !q.tasks.empty(); });

            if (q.stopping && q.tasks.empty()) break;

            task = std::move(q.tasks.front());
            q.tasks.pop();
        }

        if (task)
        {
            task();
        }
    }
}

void thread_pool::shutdown() noexcept
{
    for (auto& q : queues_)
    {
        {
            std::lock_guard lock(q->mutex);
            q->stopping = true;
        }
        q->cv.notify_all();
    }
    workers_.clear();
}

thread_pool::~thread_pool() { shutdown(); }