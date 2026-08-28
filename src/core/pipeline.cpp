#include "../../include/asyncstream/core/pipeline.h"
#include "../../include/asyncstream/operator/source.h"
#include "../../include/asyncstream/operator/sink.h"
#include <iostream>

namespace asyncstream {

Pipeline::Pipeline() : executor_(0) {}
Pipeline::~Pipeline() { Stop(); }

void Pipeline::AddSource(Source* source) { sources_.push_back(source); }
void Pipeline::AddSink(Sink* sink) { sinks_.push_back(sink); }
void Pipeline::AddOperator(StreamOperator* op) { operators_.push_back(op); }

bool Pipeline::Validate() {
    if (sources_.empty()) { std::cerr << "Pipeline: no sources!\n"; return false; }
    if (sinks_.empty()) { std::cerr << "Pipeline: no sinks!\n"; return false; }
    std::cout << "Pipeline: " << sources_.size() << " sources, " << sinks_.size() << " sinks\n";
    return true;
}

void Pipeline::Start() {
    if (running_) return; running_ = true;
    executor_.Start();
    for (auto* s : sinks_) s->Run();
    for (auto* op : operators_) op->Run();
    for (auto* s : sources_) s->Run();
}

void Pipeline::Stop() {
    if (!running_) return; running_ = false;
    for (auto* s : sources_) s->Stop();
    for (auto* op : operators_) op->Stop();
    for (auto* s : sinks_) s->Stop();
    executor_.Stop();
}

} // namespace asyncstream
