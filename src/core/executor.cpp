#include "../../include/asyncstream/core/executor.h"
#include <chrono>

namespace asyncstream {

Executor::Executor(size_t num_threads) : requested_threads_(num_threads) {}

Executor::~Executor() { Stop(); }

void Executor::Start(size_t num_threads) {
    if (running_.load()) return;                      // already started
    size_t n = num_threads > 0 ? num_threads : requested_threads_;
    if (n == 0) {
        unsigned int hw = std::thread::hardware_concurrency();
        n = (hw > 0) ? hw : 4;
    }
    running_.store(true);
    workers_.reserve(n);
    for (size_t i = 0; i < n; i++) {
        workers_.emplace_back(&Executor::WorkerLoop, this, i);
    }
}

void Executor::Stop() {
    if (!running_.exchange(false)) return;            // never started / already stopped
    cv_.notify_all();
    for (auto& w : workers_) {
        if (w.joinable()) w.join();
    }
    workers_.clear();
    std::lock_guard<std::mutex> lock(mutex_);
    std::queue<std::function<void()>> empty;
    tasks_.swap(empty);
}

void Executor::Submit(std::function<void()> task) {
    if (!running_.load() || !task) return;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        tasks_.push(std::move(task));
    }
    cv_.notify_one();
}

void Executor::WorkerLoop(size_t id) {
    (void)id;
    while (true) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait_for(lock, std::chrono::milliseconds(100), [this] {
                return !tasks_.empty() || !running_.load();
            });
            if (!running_.load() && tasks_.empty()) return;
            if (tasks_.empty()) continue;
            task = std::move(tasks_.front());
            tasks_.pop();
        }
        task();
    }
}

} // namespace asyncstream