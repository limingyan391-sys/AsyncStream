#include "../../include/asyncstream/operator/filter_op.h"
#include <thread>
#include <chrono>

namespace asyncstream {

FilterOperator::FilterOperator(std::string name, FilterFunc func)
    : name_(std::move(name)), func_(std::move(func)) {
    input_ = std::make_unique<RingBuffer>(1024);
}

FilterOperator::~FilterOperator() { Stop(); }

void FilterOperator::Run() {
    status_.store(OperatorStatus::RUNNING);
    thread_ = std::thread([this] {
        Record* in = nullptr;
        while (status_.load() == OperatorStatus::RUNNING) {
            if (input_->TryPop(&in)) {
                if (!in) continue;
                if (func_(*in)) {
                    if (downstream_input_) {
                        auto* out = new Record(std::move(*in));
                        while (!downstream_input_->TryPush(out)) {
                            std::this_thread::sleep_for(std::chrono::milliseconds(1));
                        }
                    }
                }
                delete in;
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
        status_.store(OperatorStatus::STOPPED);
    });
}

void FilterOperator::Stop() {
    status_.store(OperatorStatus::STOPPED);
    if (thread_.joinable()) thread_.join();
}

FilterFunc GreaterThan(int min_length) {
    return [min_length](const Record& r) { return (int)r.value.size() > min_length; };
}

FilterFunc Contains(const std::string& substr) {
    return [substr](const Record& r) { return r.value.find(substr) != std::string::npos; };
}

} // namespace asyncstream