#include "../../include/asyncstream/operator/window_op.h"
#include <algorithm>
#include <cstddef>
#include <cstdio>
#include <limits>
#include <sstream>

namespace asyncstream {

WindowOperator::WindowOperator(std::string name, WindowType type, int64_t window_size_ms, int64_t slide_ms)
    : name_(std::move(name)), type_(type), window_size_ms_(window_size_ms), slide_ms_(slide_ms) {
    if (type_ == WindowType::TUMBLING) slide_ms_ = window_size_ms_;
    if (slide_ms_ <= 0) slide_ms_ = window_size_ms_;
    input_ = std::make_unique<RingBuffer>(1024);
    input_gate_ = std::make_unique<BackpressureGate>(64);
    aggregator_ = CountAggregator();
}

WindowOperator::~WindowOperator() { Stop(); }

int64_t WindowOperator::AlignWindow(TimestampMs ts) const { return (ts / window_size_ms_) * window_size_ms_; }

void WindowOperator::Run() {
    status_.store(OperatorStatus::RUNNING);
    Record* in = nullptr;
    TimestampMs last_check = 0;
    while (status_.load() == OperatorStatus::RUNNING) {
        bool data = false;
        while (input_->TryPop(&in)) {
            data = true;
            ReturnCredit(input_gate_.get());
            if (!in) continue;
            TimestampMs ws = AlignWindow(in->timestamp_ms);
            // A record that targets an already-emitted window is late: drop it
            // so it can never double-count or resurrect a fired bucket.
            auto fired = fired_window_start_.find(in->key);
            if (fired != fired_window_start_.end() && ws <= fired->second) {
                ++dropped_late_;
                delete in; in = nullptr;
                continue;
            }
            TimestampMs we = ws + window_size_ms_;
            auto& buckets = windows_[in->key];
            auto it = std::find_if(buckets.begin(), buckets.end(),
                [ws](const WindowBucket& b) { return b.window_start == ws; });
            if (it == buckets.end()) {
                buckets.push_back({ws, we, {}});
                buckets.back().records.push_back(std::move(*in));
            } else {
                it->records.push_back(std::move(*in));
            }
            delete in; in = nullptr;
        }
        TimestampMs now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        if (now - last_check >= 100) {
            last_check = now;
            if (!FireDue(now)) break; // stage stopped while emitting
        }
        if (!data) StreamSleep(1);
    }
    status_.store(OperatorStatus::STOPPED);
}

bool WindowOperator::FireDue(TimestampMs now) {
    for (auto it = windows_.begin(); it != windows_.end();) {
        const std::string& key = it->first;
        auto& buckets = it->second;
        bool fired_any = false;
        int64_t max_fired = std::numeric_limits<int64_t>::min();
        for (size_t i = buckets.size(); i-- > 0;) {
            WindowBucket& b = buckets[i];
            if (b.window_end >= now || b.records.empty()) continue;
            std::string agg = aggregator_(b.records);
            Record out;
            out.key = key;
            out.value = "w[" + std::to_string(b.window_start) + "," + std::to_string(b.window_end) + "]=" + agg;
            out.timestamp_ms = b.window_end;
            if (downstream_input_) {
                auto* ptr = new Record(std::move(out));
                if (!Emit(downstream_input_, downstream_gate_, ptr, status_)) return false;
            }
            max_fired = std::max(max_fired, b.window_start);
            fired_any = true;
            buckets.erase(buckets.begin() + static_cast<std::ptrdiff_t>(i));
        }
        if (fired_any) {
            auto fired = fired_window_start_.find(key);
            if (fired == fired_window_start_.end()) fired_window_start_.emplace(key, max_fired);
            else fired->second = std::max(fired->second, max_fired);
        }
        // Reclaim the key entry once nothing is left open so a long-running
        // stream never grows unboundedly.
        if (buckets.empty()) it = windows_.erase(it);
        else ++it;
    }
    return true;
}

void WindowOperator::Stop() {
    status_.store(OperatorStatus::STOPPED);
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