#include "../../include/asyncstream/operator/filter_op.h"

namespace asyncstream {

FilterOperator::FilterOperator(std::string name, FilterFunc func)
    : name_(std::move(name)), func_(std::move(func)) {
    input_ = std::make_unique<RingBuffer>(1024);
    input_gate_ = std::make_unique<BackpressureGate>(64);
}

FilterOperator::~FilterOperator() { Stop(); }

void FilterOperator::Run() {
    status_.store(OperatorStatus::RUNNING);
    Record* in = nullptr;
    while (status_.load() == OperatorStatus::RUNNING) {
        if (!input_->TryPop(&in)) { StreamSleep(1); continue; }
        ReturnCredit(input_gate_.get());
        if (!in) continue;
        bool pass = func_ ? func_(*in) : true;
        if (pass && downstream_input_) {
            auto* out = new Record(std::move(*in));
            if (!Emit(downstream_input_, downstream_gate_, out, status_)) {
                delete in;
                break;
            }
        }
        delete in;
    }
    status_.store(OperatorStatus::STOPPED);
}

void FilterOperator::Stop() {
    status_.store(OperatorStatus::STOPPED);
}

FilterFunc GreaterThan(int min_length) {
    return [min_length](const Record& r) { return (int)r.value.size() > min_length; };
}

FilterFunc Contains(const std::string& substr) {
    return [substr](const Record& r) { return r.value.find(substr) != std::string::npos; };
}

} // namespace asyncstream