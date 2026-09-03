#include "../../include/asyncstream/operator/map_op.h"
#include <cctype>

namespace asyncstream {

MapOperator::MapOperator(std::string name, MapFunc func)
    : name_(std::move(name)), func_(std::move(func)) {
    input_ = std::make_unique<RingBuffer>(1024);
    input_gate_ = std::make_unique<BackpressureGate>(64);
}

MapOperator::~MapOperator() { Stop(); }

void MapOperator::Run() {
    status_.store(OperatorStatus::RUNNING);
    Record* in = nullptr;
    while (status_.load() == OperatorStatus::RUNNING) {
        if (!input_->TryPop(&in)) { StreamSleep(1); continue; }
        ReturnCredit(input_gate_.get());
        if (!in) continue;
        Record out;
        if (func_) func_(*in, out);
        else out = *in;
        delete in;
        auto* ptr = new Record(std::move(out));
        if (downstream_input_) {
            if (!Emit(downstream_input_, downstream_gate_, ptr, status_)) break;
        } else {
            delete ptr;
        }
    }
    status_.store(OperatorStatus::STOPPED);
}

void MapOperator::Stop() {
    status_.store(OperatorStatus::STOPPED);
}

MapFunc ToUpperCase() {
    return [](const Record& in, Record& out) {
        out = in;
        for (auto& c : out.value) c = (char)std::toupper((unsigned char)c);
    };
}

} // namespace asyncstream