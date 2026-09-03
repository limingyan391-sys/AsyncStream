#ifndef ASYNCSTREAM_CORE_TYPES_H
#define ASYNCSTREAM_CORE_TYPES_H
#include <cstdint>
#include <string>
#include <vector>
#include <functional>
#include <memory>
#include <atomic>
#include <chrono>
#include <thread>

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

// ---------------------------------------------------------------------------
// Shared runtime helpers used by every stage (Source / Operator / Sink).
//
// A backpressure gate is bound to a single hop: the producer acquires credit
// from the *downstream* gate before pushing into the downstream ring buffer,
// and the consumer returns the credit as soon as it pops the record. This
// bounds in-flight records on every hop regardless of producer speed.
// ---------------------------------------------------------------------------

inline void StreamSleep(int ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

inline bool AcquireCredit(BackpressureGate& gate, const std::atomic<OperatorStatus>& status) {
    while (status.load(std::memory_order_relaxed) == OperatorStatus::RUNNING) {
        if (gate.RequestCredit()) return true;
        StreamSleep(1);
    }
    return false;
}

// Push a heap-allocated record into the downstream ring buffer, taking
// ownership in every case. Returns true when the buffer accepted the record;
// returns false when the stage stopped while waiting (the record is released).
inline bool Emit(RingBuffer* buf, BackpressureGate* gate, Record* record,
                 const std::atomic<OperatorStatus>& status) {
    if (!buf) { delete record; return false; }
    if (gate && !AcquireCredit(*gate, status)) { delete record; return false; }
    while (status.load(std::memory_order_relaxed) == OperatorStatus::RUNNING) {
        if (buf->TryPush(record)) return true;
        StreamSleep(1);
    }
    if (gate) gate->ReturnCredit();
    delete record;
    return false;
}

inline void ReturnCredit(BackpressureGate* gate) {
    if (gate) gate->ReturnCredit();
}

using SourceFunc = std::function<bool(Record&)>;

} // namespace asyncstream
#endif