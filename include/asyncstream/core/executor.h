#ifndef ASYNCSTREAM_CORE_EXECUTOR_H
#define ASYNCSTREAM_CORE_EXECUTOR_H

#include "types.h"
#include <thread>
#include <vector>
#include <queue>
#include <mutex>
#include <condition_variable>

namespace asyncstream {

class Executor {
public:
    explicit Executor(size_t num_threads = 0);
    ~Executor();

    void Start();
    void Stop();
    void Submit(std::function<void()> task);
    size_t ThreadCount() const { return workers_.size(); }

private:
    void WorkerLoop(size_t id);
    std::vector<std::thread> workers_;
    std::queue<std::function<void()>> tasks_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::atomic<bool> running_{false};
};

} // namespace asyncstream
#endif