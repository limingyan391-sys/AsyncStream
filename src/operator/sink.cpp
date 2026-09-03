#include "../../include/asyncstream/operator/sink.h"
#include <iostream>

namespace asyncstream {

Sink::Sink(std::string name) : name_(std::move(name)) {
    input_gate_ = std::make_unique<BackpressureGate>(64);
}

void Sink::Run() {
    status_.store(OperatorStatus::RUNNING);
    Record* r = nullptr;
    while (status_.load() == OperatorStatus::RUNNING) {
        bool data = false;
        while (input_ && input_->TryPop(&r)) {
            data = true;
            ReturnCredit(input_gate_.get());
            if (!r) continue;
            Consume(*r);
            delete r; r = nullptr;
        }
        if (!data) StreamSleep(1);
    }
    status_.store(OperatorStatus::STOPPED);
}

void Sink::Stop() {
    status_.store(OperatorStatus::STOPPED);
}

PrintSink::PrintSink(const std::string& name) : Sink(name) {}

void PrintSink::Consume(const Record& record) {
    std::cout << "[" << name_ << "] key=" << record.key << " val=" << record.value << std::endl;
}

CollectSink::CollectSink(const std::string& name) : Sink(name) {}

void CollectSink::Consume(const Record& record) { records_.push_back(record); }

} // namespace asyncstream