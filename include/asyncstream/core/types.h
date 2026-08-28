#ifndef ASYNCSTREAM_CORE_TYPES_H
#define ASYNCSTREAM_CORE_TYPES_H
#include <cstdint>
#include <string>
#include <vector>
#include <functional>
#include <memory>
#include <atomic>
#include <chrono>

namespace asyncstream {
using TimestampMs = int64_t;

struct Record {
    std::string key;
    std::string value;
    TimestampMs timestamp_ms = 0;
    Record() = default;
    Record(std::string k, std::string v, TimestampMs ts = 0)
        : key(std::move(k)), value(std::move(v)), timestamp_ms(ts) {}
};

struct Watermark {
    TimestampMs timestamp_ms;
    explicit Watermark(TimestampMs ts) : timestamp_ms(ts) {}
};

class RingBuffer {
public:
    explicit RingBuffer(size_t capacity);
    ~RingBuffer();
    bool TryPush(Record* record);
    bool TryPop(Record** record);
    size_t Size() const;
    size_t Capacity() const { return capacity_; }
    bool Empty() const;
private:
    size_t capacity_;
    std::unique_ptr<Record*[]> slots_;
    std::atomic<size_t> head_{0};
    std::atomic<size_t> tail_{0};
};

class BackpressureGate {
public:
    explicit BackpressureGate(int max_credits) : max_credits_(max_credits), credits_(max_credits) {}
    bool RequestCredit() {
        int c = credits_.load(std::memory_order_relaxed);
        while (c > 0) {
            if (credits_.compare_exchange_weak(c, c - 1, std::memory_order_acq_rel))
                return true;
        }
        return false;
    }
    void ReturnCredit() {
        int c = credits_.load(std::memory_order_relaxed);
        while (c < max_credits_) {
            if (credits_.compare_exchange_weak(c, c + 1, std::memory_order_acq_rel))
                return;
        }
    }
    int Available() const { return credits_.load(); }
    void Drain() { credits_.store(max_credits_, std::memory_order_release); }
private:
    int max_credits_;
    std::atomic<int> credits_;
};

enum class OperatorStatus {
    INIT = 0, RUNNING = 1, STOPPED = 2, ERROR = 3
};

class StreamOperator {
public:
    virtual ~StreamOperator() = default;
    virtual void Run() = 0;
    virtual void Stop() = 0;
};

using SourceFunc = std::function<bool(Record&)>;

} // namespace asyncstream
#endif
