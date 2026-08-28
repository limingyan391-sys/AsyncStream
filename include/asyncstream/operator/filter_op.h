#ifndef ASYNCSTREAM_OPERATOR_FILTER_H
#define ASYNCSTREAM_OPERATOR_FILTER_H
#include "../core/types.h"
#include <string>
#include <thread>
#include <atomic>
#include <functional>

namespace asyncstream {

using FilterFunc = std::function<bool(const Record&)>;

class FilterOperator : public StreamOperator {
public:
    FilterOperator(std::string name, FilterFunc func);
    ~FilterOperator();
    void Run() override;
    void Stop() override;
    void SetUpstream(void* op) { upstream_ = op; }
    void SetDownstream(void* op) { downstream_ = op; }
    void SetDownstreamInput(RingBuffer* buf) { downstream_input_ = buf; }
    RingBuffer* Input() { return input_.get(); }
    const std::string& Name() const { return name_; }
    OperatorStatus Status() const { return status_; }
private:
    std::string name_;
    FilterFunc func_;
    std::unique_ptr<RingBuffer> input_;
    RingBuffer* downstream_input_ = nullptr;
    void* upstream_ = nullptr;
    void* downstream_ = nullptr;
    std::thread thread_;
    std::atomic<OperatorStatus> status_{OperatorStatus::INIT};
};

FilterFunc GreaterThan(int min_length);
FilterFunc Contains(const std::string& substr);

} // namespace asyncstream
#endif
