#ifndef ASYNCSTREAM_OPERATOR_MAP_H
#define ASYNCSTREAM_OPERATOR_MAP_H
#include "../core/types.h"
#include <string>
#include <atomic>
#include <functional>
#include <memory>

namespace asyncstream {

using MapFunc = std::function<void(const Record& in, Record& out)>;

class MapOperator : public StreamOperator {
public:
    MapOperator(std::string name, MapFunc func);
    ~MapOperator() override;
    void Run() override;
    void Stop() override;
    void SetDownstreamInput(RingBuffer* buf, BackpressureGate* gate) {
        downstream_input_ = buf;
        downstream_gate_ = gate;
    }
    RingBuffer* Input() { return input_.get(); }
    BackpressureGate* InputGate() { return input_gate_.get(); }
    const std::string& Name() const { return name_; }
    OperatorStatus Status() const { return status_.load(); }
private:
    std::string name_;
    MapFunc func_;
    std::unique_ptr<RingBuffer> input_;
    std::unique_ptr<BackpressureGate> input_gate_;
    RingBuffer* downstream_input_ = nullptr;
    BackpressureGate* downstream_gate_ = nullptr;
    std::atomic<OperatorStatus> status_{OperatorStatus::INIT};
};

MapFunc ToUpperCase();

} // namespace asyncstream
#endif