#ifndef ASYNCSTREAM_CORE_PIPELINE_H
#define ASYNCSTREAM_CORE_PIPELINE_H
#include "types.h"
#include "executor.h"
#include <vector>
#include <string>
#include <atomic>

namespace asyncstream {
class Source;
class Sink;

// Orchestrates a stage graph. On Start() every Source / Operator / Sink is
// submitted to the shared Executor as a long-running task; the pool is sized
// to at least the number of stages so no long-running task can starve others.
class Pipeline {
public:
    explicit Pipeline(size_t workers = 0);
    ~Pipeline();
    void AddSource(Source* source);
    void AddSink(Sink* sink);
    void AddOperator(StreamOperator* op);
    bool Validate();
    void Start();
    void Stop();
    size_t StageCount() const { return sources_.size() + operators_.size() + sinks_.size(); }
private:
    Executor executor_;
    size_t workers_ = 0;
    std::vector<Source*> sources_;
    std::vector<Sink*> sinks_;
    std::vector<StreamOperator*> operators_;
    std::atomic<bool> running_{false};
};
} // namespace asyncstream
#endif