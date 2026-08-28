#ifndef ASYNCSTREAM_OPERATOR_SOURCE_H
#define ASYNCSTREAM_OPERATOR_SOURCE_H
#include "../core/types.h"
#include <string>
#include <vector>
#include <thread>
#include <atomic>

namespace asyncstream {

class Source {
public:
    explicit Source(std::string name);
    virtual ~Source() = default;
    virtual bool Next(Record& record) = 0;
    void Run();
    void Stop();
    void SetDownstream(void* op) { downstream_ = op; }
    void SetDownstreamInput(RingBuffer* buf) { downstream_input_ = buf; }
    void* GetDownstream() const { return downstream_; }
    BackpressureGate* Backpressure() { return bp_.get(); }
    const std::string& Name() const { return name_; }
    OperatorStatus Status() const { return status_; }
protected:
    std::string name_;
    std::unique_ptr<BackpressureGate> bp_;
    RingBuffer* downstream_input_ = nullptr;
    void* downstream_ = nullptr;
    std::thread thread_;
    std::atomic<OperatorStatus> status_{OperatorStatus::INIT};
};

class SequenceSource : public Source {
public:
    SequenceSource(const std::string& name, int count, int interval_ms = 0);
    bool Next(Record& record) override;
private:
    int max_count_, current_ = 0, interval_ms_;
};

class FileLineSource : public Source {
public:
    FileLineSource(const std::string& name, const std::string& filepath);
    bool Next(Record& record) override;
private:
    FILE* file_ = nullptr;
    std::string filepath_;
};

class VectorSource : public Source {
public:
    VectorSource(const std::string& name, std::vector<Record> records);
    bool Next(Record& record) override;
private:
    std::vector<Record> records_;
    size_t current_ = 0;
};

} // namespace asyncstream
#endif
