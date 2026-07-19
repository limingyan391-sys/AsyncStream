#include "../../include/asyncstream/core/executor.h"

namespace asyncstream {

Executor::Executor(size_t num_threads) {
    if (num_threads == 0) {
        unsigned int hw = std::thread::hardware_concurrency();
        num_threads = (hw > 0) ? hw : 4;
    }
    workers_.reserve(num_threads);
    for (size_t i = 0; i < num_threads; i++) {
        workers_.emplace_back(&Executor::WorkerLoop, this, i);
    }
}

Executor::~Executor() { Stop(); }

void Executor::Start() {
    running_ = true;
}

void Executor::Stop() {
    running_ = false;
    cv_.notify_all();
    for (auto& w : workers_) {
        if (w.joinable()) w.join();
    }
}

void Executor::Submit(std::function<void()> task) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        tasks_.push(std::move(task));
    }
    cv_.notify_one();
}

void Executor::WorkerLoop(size_t id) {
    (void)id;
    while (running_) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait_for(lock, std::chrono::milliseconds(100), [this] {
                return !tasks_.empty() || !running_;
            });
            if (!running_ && tasks_.empty()) return;
            if (tasks_.empty()) continue;
            task = std::move(tasks_.front());
            tasks_.pop();
        }
        if (task) task();
    }
}

} // namespace asyncstream