#ifndef ASYNCSTREAM_OPERATOR_WINDOW_H
#define ASYNCSTREAM_OPERATOR_WINDOW_H
#include "../core/types.h"
#include <string>
#include <thread>
#include <atomic>
#include <functional>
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
    ~WindowOperator();
    void Run() override;
    void Stop() override;
    void SetUpstream(void* op) { upstream_ = op; }
    void SetDownstream(void* op) { downstream_ = op; }
    void SetDownstreamInput(RingBuffer* buf) { downstream_input_ = buf; }
    RingBuffer* Input() { return input_.get(); }
    const std::string& Name() const { return name_; }
    OperatorStatus Status() const { return status_; }
    void SetAggregator(WindowAggFunc func) { aggregator_ = std::move(func); }
private:
    int64_t AlignWindow(TimestampMs ts) const;
    std::string name_;
    WindowType type_;
    int64_t window_size_ms_, slide_ms_;
    WindowAggFunc aggregator_;
    std::unique_ptr<RingBuffer> input_;
    RingBuffer* downstream_input_ = nullptr;
    void* upstream_ = nullptr;
    void* downstream_ = nullptr;
    std::thread thread_;
    std::atomic<OperatorStatus> status_{OperatorStatus::INIT};
    struct WindowBucket { int64_t window_start, window_end; std::vector<Record> records; };
    std::unordered_map<std::string, std::vector<WindowBucket>> windows_;
};

WindowAggFunc CountAggregator();
WindowAggFunc SumAggregator();
WindowAggFunc AvgAggregator();
WindowAggFunc ConcatAggregator();

} // namespace asyncstream
#endif
