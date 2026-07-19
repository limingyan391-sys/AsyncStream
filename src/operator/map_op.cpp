#include "../../include/asyncstream/operator/map_op.h"
#include <thread>
#include <chrono>

namespace asyncstream {

MapOperator::MapOperator(std::string name, MapFunc func)
    : name_(std::move(name)), func_(std::move(func)) {
    input_ = std::make_unique<RingBuffer>(1024);
    bp_ = std::make_unique<BackpressureGate>(64);
}

MapOperator::~MapOperator() { Stop(); }

void MapOperator::Run() {
    status_.store(OperatorStatus::RUNNING);
    thread_ = std::thread([this] {
        Record* in = nullptr;
        while (status_.load() == OperatorStatus::RUNNING) {
            if (input_->TryPop(&in)) {
                if (!in) continue;
                Record out;
                if (func_) func_(*in, out);
                else out = *in;
                delete in;
                if (downstream_input_) {
                    auto* ptr = new Record(std::move(out));
                    while (!downstream_input_->TryPush(ptr)) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    }
                }
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
        status_.store(OperatorStatus::STOPPED);
    });
}

void MapOperator::Stop() {
    status_.store(OperatorStatus::STOPPED);
    if (thread_.joinable()) thread_.join();
}

MapFunc ToUpperCase() {
    return [](const Record& in, Record& out) {
        out = in;
        for (auto& c : out.value) c = (char)std::toupper((unsigned char)c);
    };
}

} // namespace asyncstream