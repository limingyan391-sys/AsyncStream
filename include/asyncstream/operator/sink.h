#ifndef ASYNCSTREAM_OPERATOR_SINK_H
#define ASYNCSTREAM_OPERATOR_SINK_H
#include "../core/types.h"
#include <string>
#include <thread>
#include <atomic>

namespace asyncstream {

class Sink {
public:
    explicit Sink(std::string name);
    virtual ~Sink() = default;
    virtual void Consume(const Record& record) = 0;
    void Run();
    void Stop();
    void SetUpstream(void* op) { upstream_ = op; }
    void SetUpstreamInput(RingBuffer* buf) { input_ = buf; }
    RingBuffer* Input() { return input_; }
    const std::string& Name() const { return name_; }
    OperatorStatus Status() const { return status_; }
protected:
    std::string name_;
    RingBuffer* input_ = nullptr;
    void* upstream_ = nullptr;
    std::thread thread_;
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