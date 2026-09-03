#include "../../include/asyncstream/operator/flat_map_op.h"
#include <sstream>

namespace asyncstream {

FlatMapOperator::FlatMapOperator(std::string name, FlatMapFunc func)
    : name_(std::move(name)), func_(std::move(func)) {
    input_ = std::make_unique<RingBuffer>(1024);
    input_gate_ = std::make_unique<BackpressureGate>(64);
}

FlatMapOperator::~FlatMapOperator() { Stop(); }

void FlatMapOperator::Run() {
    status_.store(OperatorStatus::RUNNING);
    Record* in = nullptr;
    while (status_.load() == OperatorStatus::RUNNING) {
        if (!input_->TryPop(&in)) { StreamSleep(1); continue; }
        ReturnCredit(input_gate_.get());
        if (!in) continue;
        if (func_) {
            func_(*in, [this](Record&& out) {
                if (!downstream_input_) return; // not wired; drop
                auto* ptr = new Record(std::move(out));
                if (!Emit(downstream_input_, downstream_gate_, ptr, status_)) return;
            });
        }
        delete in;
    }
    status_.store(OperatorStatus::STOPPED);
}

void FlatMapOperator::Stop() {
    status_.store(OperatorStatus::STOPPED);
}

FlatMapFunc SplitWords() {
    return [](const Record& in, const EmitFunc& emit) {
        std::istringstream iss(in.value);
        std::string word;
        while (iss >> word) emit(Record(word, word, in.timestamp_ms));
    };
}

} // namespace asyncstream