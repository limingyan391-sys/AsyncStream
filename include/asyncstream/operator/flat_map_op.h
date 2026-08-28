#ifndef ASYNCSTREAM_OPERATOR_FLATMAP_H
#define ASYNCSTREAM_OPERATOR_FLATMAP_H
#include "../core/types.h"
#include <string>
#include <thread>
#include <atomic>
#include <functional>

namespace asyncstream {

using EmitFunc = std::function<void(Record&&)>;
using FlatMapFunc = std::function<void(const Record& in, const EmitFunc& emit)>;

class FlatMapOperator : public StreamOperator {
public:
    FlatMapOperator(std::string name, FlatMapFunc func);
    ~FlatMapOperator();
    void Run() override;
    void Stop() override;
    void SetUpstream(void* op) { upstream_ = op; }
    void SetDownstream(void* op) { downstream_ = op; }
    void SetDownstreamInput(RingBuffer* buf) { downstream_input_ = buf; }
    RingBuffer* Input() { return input_.get(); }
    BackpressureGate* Backpressure() { return bp_.get(); }
    const std::string& Name() const { return name_; }
    OperatorStatus Status() const { return status_; }
private:
    std::string name_;
    FlatMapFunc func_;
    std::unique_ptr<RingBuffer> input_;
    std::unique_ptr<BackpressureGate> bp_;
    RingBuffer* downstream_input_ = nullptr;
    void* upstream_ = nullptr;
    void* downstream_ = nullptr;
    std::thread thread_;
    std::atomic<OperatorStatus> status_{OperatorStatus::INIT};
};

FlatMapFunc SplitWords();

} // namespace asyncstream
#endif
