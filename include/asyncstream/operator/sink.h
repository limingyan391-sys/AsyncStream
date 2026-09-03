#ifndef ASYNCSTREAM_OPERATOR_SINK_H
#define ASYNCSTREAM_OPERATOR_SINK_H
#include "../core/types.h"
#include <string>
#include <vector>
#include <atomic>
#include <memory>

namespace asyncstream {

// Terminal consumer. Owns the backpressure gate for its input hop: upstream
// producers acquire credit from InputGate() before pushing into Input().
class Sink {
public:
    explicit Sink(std::string name);
    virtual ~Sink() = default;
    virtual void Consume(const Record& record) = 0;
    void Run();
    void Stop();
    void SetUpstreamInput(RingBuffer* buf) { input_ = buf; }
    RingBuffer* Input() { return input_; }
    BackpressureGate* InputGate() { return input_gate_.get(); }
    const std::string& Name() const { return name_; }
    OperatorStatus Status() const { return status_.load(); }
protected:
    std::string name_;
    RingBuffer* input_ = nullptr;
    std::unique_ptr<BackpressureGate> input_gate_;
    std::atomic<OperatorStatus> status_{OperatorStatus::INIT};
};

class PrintSink : public Sink {
public:
    PrintSink(const std::string& name);
    void Consume(const Record& record) override;
};

class CollectSink : public Sink {
public:
    CollectSink(const std::string& name);
    void Consume(const Record& record) override;
    std::vector<Record> Collected() const { return records_; }
    size_t Count() const { return records_.size(); }
private:
    std::vector<Record> records_;
};

} // namespace asyncstream
#endif