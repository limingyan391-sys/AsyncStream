#include "../../include/asyncstream/operator/window_op.h"
#include <algorithm>
#include <cstdio>
#include <sstream>
#include <thread>
#include <chrono>

namespace asyncstream {

WindowOperator::WindowOperator(std::string name, WindowType type, int64_t window_size_ms, int64_t slide_ms)
    : name_(std::move(name)), type_(type), window_size_ms_(window_size_ms), slide_ms_(slide_ms) {
    if (type_ == WindowType::TUMBLING) slide_ms_ = window_size_ms_;
    if (slide_ms_ <= 0) slide_ms_ = window_size_ms_;
    input_ = std::make_unique<RingBuffer>(1024);
    aggregator_ = CountAggregator();
}

WindowOperator::~WindowOperator() { Stop(); }

int64_t WindowOperator::AlignWindow(TimestampMs ts) const { return (ts / window_size_ms_) * window_size_ms_; }

void WindowOperator::Run() {
    status_.store(OperatorStatus::RUNNING);
    thread_ = std::thread([this] {
        Record* r = nullptr;
        TimestampMs last_check = 0;
        while (status_.load() == OperatorStatus::RUNNING) {
            bool found = false;
            while (input_->TryPop(&r)) {
                if (!r) continue; found = true;
                TimestampMs ws = AlignWindow(r->timestamp_ms);
                TimestampMs we = ws + window_size_ms_;
                auto& buckets = windows_[r->key];
                auto it = std::find_if(buckets.begin(), buckets.end(),
                    [ws](const WindowBucket& b) { return b.window_start == ws; });
                if (it == buckets.end()) {
                    buckets.push_back({ws, we, {}});
                    buckets.back().records.push_back(std::move(*r));
                } else {
                    it->records.push_back(std::move(*r));
                }
                delete r; r = nullptr;
            }
            auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();
            if (now - last_check > 100) {
                last_check = now;
                for (auto& [k, buckets] : windows_) {
                    for (auto& b : buckets) {
                        if (b.window_end < now && !b.records.empty()) {
                            std::string agg = aggregator_(b.records);
                            Record out;
                            out.key = k;
                            out.value = "w[" + std::to_string(b.window_start) + "," + std::to_string(b.window_end) + "]=" + agg;
                            out.timestamp_ms = b.window_end;
                            b.records.clear();
                            if (downstream_input_) {
                                auto* ptr = new Record(std::move(out));
                                while (!downstream_input_->TryPush(ptr)) {
                                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                                }
                            }
                        }
                    }
                }
            }
            if (!found) std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        status_.store(OperatorStatus::STOPPED);
    });
}

void WindowOperator::Stop() {
    status_.store(OperatorStatus::STOPPED);
    if (thread_.joinable()) thread_.join();
}

WindowAggFunc CountAggregator() {
    return [](const std::vector<Record>& records) -> std::string { return std::to_string(records.size()); };
}

WindowAggFunc SumAggregator() {
    return [](const std::vector<Record>& records) -> std::string {
        int64_t sum = 0; for (auto& r : records) { try { sum += std::stoll(r.value); } catch (...) {} }
        return std::to_string(sum);
    };
}

WindowAggFunc AvgAggregator() {
    return [](const std::vector<Record>& records) -> std::string {
        double sum = 0; int n = 0;
        for (auto& r : records) { try { sum += std::stod(r.value); n++; } catch (...) {} }
        char buf[64];
        if (n > 0) snprintf(buf, sizeof(buf), "avg=%.2f n=%d", sum / n, n);
        else snprintf(buf, sizeof(buf), "avg=0 n=0");
        return buf;
    };
}

WindowAggFunc ConcatAggregator() {
    return [](const std::vector<Record>& records) -> std::string {
        std::ostringstream oss;
        for (size_t i = 0; i < records.size(); i++) { if (i > 0) oss << ","; oss << records[i].value; }
        return oss.str();
    };
}

} // namespace asyncstream
