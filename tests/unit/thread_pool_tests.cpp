#include "one-xfs-sync/utils/thread_pool.hpp"

#include <cassert>
#include <iostream>
#include <set>

namespace
{

using namespace std::chrono_literals;

// Проверка unique_task (пустой объект, move-only захват и lvalue-функтор)
void test_unique_task_semantics()
{
    unique_task empty_task;
    assert(!empty_task);
    empty_task(); // Вызов пустого unique_task не должен падать

    // Захват некопируемого std::unique_ptr (аналог unique_fd)
    auto ptr = std::make_unique<int>(42);
    int extracted_value = 0;

    unique_task move_only_task([p = std::move(ptr), &extracted_value]() {
        extracted_value = *p;
    });
    assert(static_cast<bool>(move_only_task));
    assert(ptr == nullptr);

    // Перемещение unique_task
    unique_task moved_task = std::move(move_only_task);
    assert(!move_only_task);
    assert(static_cast<bool>(moved_task));

    moved_task();
    assert(extracted_value == 42);

    // Проверка передачи lvalue-функтора (копируемого)
    int counter = 0;
    auto lvalue_fn = [&counter]() { ++counter; };
    unique_task from_lvalue(lvalue_fn);
    from_lvalue();
    assert(counter == 1);

    std::cout << "[PASS] test_unique_task_semantics\n";
}

// Защита от создания пула с 0 потоками
void test_thread_pool_invalid_size()
{
    bool thrown = false;
    try
    {
        thread_pool pool(0);
    }
    catch (const std::invalid_argument&)
    {
        thrown = true;
    }
    assert(thrown);
    std::cout << "[PASS] test_thread_pool_invalid_size\n";
}

// Массовая отправка move-only задач через submit (Round-Robin)
void test_submit_concurrent_move_only_tasks()
{
    constexpr std::size_t kThreads = 4;
    constexpr int kTasks = 1000;

    thread_pool pool(kThreads);
    std::atomic<int> completed{0};
    std::atomic<int> sum{0};

    for (int i = 1; i <= kTasks; ++i)
    {
        auto payload = std::make_unique<int>(i);
        bool ok = pool.submit([p = std::move(payload), &completed, &sum]() {
            sum.fetch_add(*p, std::memory_order_relaxed);
            completed.fetch_add(1, std::memory_order_relaxed);
        });
        assert(ok);
    }

    pool.shutdown(); // Дожидается выполнения всех 1000 задач
    assert(completed.load() == kTasks);
    assert(sum.load() == (kTasks * (kTasks + 1)) / 2);

    std::cout << "[PASS] test_submit_concurrent_move_only_tasks\n";
}

// Привязка задач к конкретным воркерам через submit_to (модель XFS AG)
void test_submit_to_specific_worker_affinity()
{
    constexpr std::size_t kWorkers = 4;
    thread_pool pool(kWorkers);

    std::vector<std::thread::id> worker_ids(kWorkers);
    std::atomic<std::size_t> ready_count{0};

    // Фиксируем thread::id каждого из 4 рабочих потоков
    for (std::size_t w = 0; w < kWorkers; ++w)
    {
        assert(pool.submit_to(w, [w, &worker_ids, &ready_count]() {
            worker_ids[w] = std::this_thread::get_id();
            ready_count.fetch_add(1, std::memory_order_release);
        }));
    }

    for (int i = 0; i < 100 && ready_count.load(std::memory_order_acquire) < kWorkers; ++i)
    {
        std::this_thread::sleep_for(2ms);
    }
    assert(ready_count.load() == kWorkers);

    // Проверяем, что все потоки уникальны
    std::set<std::thread::id> unique_ids(worker_ids.begin(), worker_ids.end());
    assert(unique_ids.size() == kWorkers);

    // Отправляем 40 задач с привязкой (включая индекс > kWorkers для проверки остатка по модулю)
    std::atomic<int> mismatches{0};
    std::atomic<int> processed{0};

    for (std::size_t i = 0; i < 40; ++i)
    {
        const std::size_t target_ag = i;
        const std::size_t expected_worker = target_ag % kWorkers;

        assert(pool.submit_to(target_ag, [expected_worker, &worker_ids, &mismatches, &processed]() {
            if (std::this_thread::get_id() != worker_ids[expected_worker])
            {
                mismatches.fetch_add(1, std::memory_order_relaxed);
            }
            processed.fetch_add(1, std::memory_order_relaxed);
        }));
    }

    pool.shutdown();
    assert(processed.load() == 40);
    assert(mismatches.load() == 0);

    std::cout << "[PASS] test_submit_to_specific_worker_affinity\n";
}

// Повторный shutdown() безопасен, а submit() после shutdown() возвращает false
void test_shutdown_rejects_new_tasks()
{
    thread_pool pool(2);
    std::atomic<int> count{0};

    assert(pool.submit([&count]() {
        std::this_thread::sleep_for(10ms);
        count.fetch_add(1);
    }));

    pool.shutdown();
    pool.shutdown(); // Повторный вызов не должен падать

    assert(count.load() == 1);
    assert(!pool.submit([&count]() { count.fetch_add(1); }));
    assert(!pool.submit_to(0, [&count]() { count.fetch_add(1); }));
    assert(count.load() == 1);

    std::cout << "[PASS] test_shutdown_rejects_new_tasks\n";
}

} // namespace

int main()
{
    test_unique_task_semantics();
    test_thread_pool_invalid_size();
    test_submit_concurrent_move_only_tasks();
    test_submit_to_specific_worker_affinity();
    test_shutdown_rejects_new_tasks();
    std::cout << "All thread_pool tests passed!\n";
    return 0;
}