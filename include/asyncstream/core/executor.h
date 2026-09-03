#ifndef ASYNCSTREAM_CORE_EXECUTOR_H
#define ASYNCSTREAM_CORE_EXECUTOR_H

#include <functional>
#include <atomic>
#include <thread>
#include <vector>
#include <queue>
#include <mutex>
#include <condition_variable>

namespace asyncstream {

// Minimal work-stealing-free thread pool used by Pipeline to schedule every
// stage (Source / Operator / Sink) as a long-running task. Threads are created
// on Start() and joined on Stop().
class Executor {
public:
    explicit Executor(size_t num_threads = 0);   // 0 -> auto-sized at Start()
    ~Executor();

    void Start(size_t num_threads = 0);          // spawn workers (idempotent)
    void Stop();                                 // signal + join all workers
    void Submit(std::function<void()> task);     // queued only while running
    size_t ThreadCount() const { return workers_.size(); }

private:
    void WorkerLoop(size_t id);
    size_t requested_threads_;
    std::vector<std::thread> workers_;
    std::queue<std::function<void()>> tasks_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::atomic<bool> running_{false};
};

} // namespace asyncstream
#endif