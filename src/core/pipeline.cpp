#include "../../include/asyncstream/core/pipeline.h"
#include "../../include/asyncstream/operator/source.h"
#include "../../include/asyncstream/operator/sink.h"
#include <iostream>

namespace asyncstream {

Pipeline::Pipeline(size_t workers) : workers_(workers) {}
Pipeline::~Pipeline() { Stop(); }

void Pipeline::AddSource(Source* source) { sources_.push_back(source); }
void Pipeline::AddSink(Sink* sink) { sinks_.push_back(sink); }
void Pipeline::AddOperator(StreamOperator* op) { operators_.push_back(op); }

bool Pipeline::Validate() {
    if (sources_.empty()) { std::cerr << "Pipeline: no sources!\n"; return false; }
    if (sinks_.empty()) { std::cerr << "Pipeline: no sinks!\n"; return false; }
    std::cout << "Pipeline: " << sources_.size() << " sources, "
              << operators_.size() << " operators, " << sinks_.size() << " sinks\n";
    return true;
}

void Pipeline::Start() {
    if (running_.exchange(true)) return;
    size_t n = StageCount();
    if (workers_ > n) n = workers_;
    if (n == 0) n = 1;
    executor_.Start(n);                       // spawn the pool first
    for (auto* s : sinks_) executor_.Submit([s] { s->Run(); });
    for (auto* op : operators_) executor_.Submit([op] { op->Run(); });
    for (auto* s : sources_) executor_.Submit([s] { s->Run(); });
}

void Pipeline::Stop() {
    if (!running_.exchange(false)) return;
    for (auto* s : sources_) s->Stop();       // upstream first ...
    for (auto* op : operators_) op->Stop();
    for (auto* s : sinks_) s->Stop();
    executor_.Stop();                          // ... then wait for every stage loop
}

} // namespace asyncstream