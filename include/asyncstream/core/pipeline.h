#ifndef ASYNCSTREAM_CORE_PIPELINE_H
#define ASYNCSTREAM_CORE_PIPELINE_H
#include "types.h"
#include "executor.h"
#include <vector>
#include <string>
#include <memory>

namespace asyncstream {
class Source;
class Sink;

class Pipeline {
public:
    Pipeline();
    ~Pipeline();
    void AddSource(Source* source);
    void AddSink(Sink* sink);
    void AddOperator(StreamOperator* op);
    bool Validate();
    void Start();
    void Stop();
private:
    Executor executor_;
    std::vector<Source*> sources_;
    std::vector<Sink*> sinks_;
    std::vector<StreamOperator*> operators_;
    bool running_ = false;
};
} // namespace asyncstream
#endif
