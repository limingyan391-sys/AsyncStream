#include "../../include/asyncstream/operator/sink.h"
#include <iostream>
#include <thread>
#include <chrono>

namespace asyncstream {

Sink::Sink(std::string name) : name_(std::move(name)) {}

void Sink::Run() {
    status_.store(OperatorStatus::RUNNING);
    thread_ = std::thread([this] {
        while (status_.load() == OperatorStatus::RUNNING) {
            if (!input_) { std::this_thread::sleep_for(std::chrono::milliseconds(10)); continue; }
            Record* r = nullptr;
            while (input_->TryPop(&r)) {
                if (r) { Consume(*r); delete r; }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        status_.store(OperatorStatus::STOPPED);
    });
}

void Sink::Stop() {
    status_.store(OperatorStatus::STOPPED);
    if (thread_.joinable()) thread_.join();
}

PrintSink::PrintSink(const std::string& name) : Sink(name) {}

void PrintSink::Consume(const Record& record) {
    std::cout << "[" << name_ << "] key=" << record.key << " val=" << record.value << std::endl;
}

CollectSink::CollectSink(const std::string& name) : Sink(name) {}

void CollectSink::Consume(const Record& record) { records_.push_back(record); }

} // namespace asyncstream