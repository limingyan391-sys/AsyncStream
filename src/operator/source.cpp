#include "../../include/asyncstream/operator/source.h"
#include <chrono>
#include <thread>

namespace asyncstream {

Source::Source(std::string name) : name_(std::move(name)) {
    bp_ = std::make_unique<BackpressureGate>(64);
}

void Source::Run() {
    status_.store(OperatorStatus::RUNNING);
    thread_ = std::thread([this] {
        Record record;
        while (status_.load() == OperatorStatus::RUNNING) {
            if (!bp_->RequestCredit()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                continue;
            }
            if (!Next(record)) { bp_->ReturnCredit(); break; }
            auto* r = new Record(std::move(record));
            if (downstream_input_) {
                while (!downstream_input_->TryPush(r)) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            }
            record = Record();
        }
        status_.store(OperatorStatus::STOPPED);
    });
}

void Source::Stop() {
    status_.store(OperatorStatus::STOPPED);
    if (thread_.joinable()) thread_.join();
}

SequenceSource::SequenceSource(const std::string& name, int count, int interval_ms)
    : Source(name), max_count_(count), interval_ms_(interval_ms) {}

bool SequenceSource::Next(Record& record) {
    if (current_ >= max_count_) return false;
    record.key = "seq";
    record.value = std::to_string(current_);
    record.timestamp_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    current_++;
    if (interval_ms_ > 0) std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms_));
    return true;
}

FileLineSource::FileLineSource(const std::string& name, const std::string& filepath)
    : Source(name), filepath_(filepath) {}

bool FileLineSource::Next(Record& record) {
    if (!file_ && !filepath_.empty()) file_ = fopen(filepath_.c_str(), "r");
    if (!file_) return false;
    char buf[4096];
    if (!fgets(buf, sizeof(buf), file_)) { fclose(file_); file_ = nullptr; return false; }
    std::string line(buf);
    if (!line.empty() && line.back() == '\n') line.pop_back();
    if (!line.empty() && line.back() == '\r') line.pop_back();
    record.key = "line"; record.value = std::move(line);
    record.timestamp_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    return true;
}

VectorSource::VectorSource(const std::string& name, std::vector<Record> records)
    : Source(name), records_(std::move(records)) {}

bool VectorSource::Next(Record& record) {
    if (current_ >= records_.size()) return false;
    record = records_[current_++];
    return true;
}

} // namespace asyncstream
