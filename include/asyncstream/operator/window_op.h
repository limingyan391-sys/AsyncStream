#ifndef ASYNCSTREAM_OPERATOR_WINDOW_H
#define ASYNCSTREAM_OPERATOR_WINDOW_H
#include "../core/types.h"
#include <string>
#include <atomic>
#include <functional>
#include <memory>
#include <unordered_map>
#include <vector>

namespace asyncstream {

struct WindowResult {
    std::string key; int64_t window_start_ms; int64_t window_end_ms; std::string aggregated_value;
};

using WindowAggFunc = std::function<std::string(const std::vector<Record>&)>;

class WindowOperator : public StreamOperator {
public:
    enum class WindowType { TUMBLING, SLIDING };
    WindowOperator(std::string name, WindowType type, int64_t window_size_ms, int64_t slide_ms = 0);
    ~WindowOperator() override;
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
    void SetAggregator(WindowAggFunc func) { aggregator_ = std::move(func); }
    // Observability (used by tests): open (not-yet-fired) buckets and records
    // dropped because their window had already been emitted.
    size_t WindowCount() const { return windows_.size(); }
    size_t DroppedLate() const { return dropped_late_.load(); }
private:
    int64_t AlignWindow(TimestampMs ts) const;
    bool FireDue(TimestampMs now);
    std::string name_;
    WindowType type_;
    int64_t window_size_ms_, slide_ms_;
    WindowAggFunc aggregator_;
    std::unique_ptr<RingBuffer> input_;
    std::unique_ptr<BackpressureGate> input_gate_;
    RingBuffer* downstream_input_ = nullptr;
    BackpressureGate* downstream_gate_ = nullptr;
    std::atomic<OperatorStatus> status_{OperatorStatus::INIT};
    struct WindowBucket { int64_t window_start, window_end; std::vector<Record> records; };
    std::unordered_map<std::string, std::vector<WindowBucket>> windows_;
    std::unordered_map<std::string, int64_t> fired_window_start_;
    std::atomic<size_t> dropped_late_{0};
};

WindowAggFunc CountAggregator();
WindowAggFunc SumAggregator();
WindowAggFunc AvgAggregator();
WindowAggFunc ConcatAggregator();

} // namespace asyncstream
#endif