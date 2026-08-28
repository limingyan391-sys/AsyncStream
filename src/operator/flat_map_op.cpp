#include "../../include/asyncstream/operator/flat_map_op.h"
#include <thread>
#include <chrono>
#include <sstream>

namespace asyncstream {

FlatMapOperator::FlatMapOperator(std::string name, FlatMapFunc func)
    : name_(std::move(name)), func_(std::move(func)) {
    input_ = std::make_unique<RingBuffer>(1024);
    bp_ = std::make_unique<BackpressureGate>(64);
}

FlatMapOperator::~FlatMapOperator() { Stop(); }

void FlatMapOperator::Run() {
    status_.store(OperatorStatus::RUNNING);
    thread_ = std::thread([this] {
        Record* in = nullptr;
        while (status_.load() == OperatorStatus::RUNNING) {
            if (input_->TryPop(&in)) {
                if (!in) continue;
                if (func_) {
                    func_(*in, [this](Record&& out) {
                        if (downstream_input_) {
                            auto* ptr = new Record(std::move(out));
                            while (!downstream_input_->TryPush(ptr)) {
                                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                            }
                        }
                    });
                }
                delete in;
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
        status_.store(OperatorStatus::STOPPED);
    });
}

void FlatMapOperator::Stop() {
    status_.store(OperatorStatus::STOPPED);
    if (thread_.joinable()) thread_.join();
}

FlatMapFunc SplitWords() {
    return [](const Record& in, const EmitFunc& emit) {
        std::istringstream iss(in.value);
        std::string word;
        while (iss >> word) emit(Record(word, word, in.timestamp_ms));
    };
}

} // namespace asyncstream
