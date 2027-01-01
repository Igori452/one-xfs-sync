#pragma once

#include <memory>
#include <condition_variable>
#include <queue>
#include <thread>

class thread_pool;
using thread_pool_ref_t = std::shared_ptr<thread_pool>;

class unique_task 
{
    private:
        struct concept_t
        {
            virtual void invoke() = 0;
            virtual ~concept_t() = default;
        };

        template <typename Func>
        struct model_t final : concept_t
        {
            Func func;

            template <typename F>
            explicit model_t(F&& f);
            void invoke() override;
        };

        std::unique_ptr<concept_t> ptr_;
        
    public:
        unique_task() noexcept = default;

        template <typename Func>
            requires(!std::same_as<std::decay_t<Func>, unique_task>)
        explicit unique_task(Func&& f);

        unique_task(const unique_task&) = delete;
        unique_task& operator=(const unique_task&) = delete;

        unique_task(unique_task&&) noexcept = default;
        unique_task& operator=(unique_task&&) noexcept = default;
        
        explicit operator bool() const noexcept;
        void operator()();
};

class thread_pool 
{
    private:
        struct worker_queue
        {
            std::mutex mutex;
            std::condition_variable cv;
            std::queue<unique_task> tasks;
            bool stopping {false};
        };

        std::vector<std::unique_ptr<worker_queue>> queues_;
        std::vector<std::jthread> workers_;
        std::atomic<std::size_t> rr_index_ {0};

        void worker_loop(std::size_t idx);

    public:
        explicit thread_pool(std::size_t thread_count);

        thread_pool(const thread_pool&) = delete;
        thread_pool& operator=(const thread_pool&) = delete;

        template <typename Func>
        bool submit(Func&& func);

        template <typename Func>
        bool submit_to(std::size_t worker_idx, Func&& func);

        void shutdown() noexcept;
        ~thread_pool();
};


template <typename Func>
template <typename F>
unique_task::model_t<Func>::model_t(F&& f) : func(std::forward<F>(f)) {}

template <typename Func>
void unique_task::model_t<Func>::invoke() { func(); }

template <typename Func>
    requires(!std::same_as<std::decay_t<Func>, unique_task>)
unique_task::unique_task(Func&& f) : ptr_(std::make_unique<model_t<std::decay_t<Func>>>(std::forward<Func>(f))) {}

template <typename Func>
bool thread_pool::submit(Func&& func)
{
    std::size_t worker_idx {rr_index_.fetch_add(1, std::memory_order_relaxed)};
    return submit_to(worker_idx, std::forward<Func>(func));
}

template <typename Func>
bool thread_pool::submit_to(std::size_t worker_idx, Func&& func)
{
    auto& q {*queues_[worker_idx % queues_.size()]};
    {
        std::lock_guard lock(q.mutex);
        if (q.stopping) return false;
        q.tasks.emplace(std::forward<Func>(func));
    }
    q.cv.notify_one();
    return true;
}