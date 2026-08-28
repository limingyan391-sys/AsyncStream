#include "asyncstream/operator/source.h"
#include "asyncstream/operator/flat_map_op.h"
#include "asyncstream/operator/window_op.h"
#include "asyncstream/operator/sink.h"
#include "asyncstream/core/pipeline.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>

using namespace asyncstream;

int main() {
    std::cout << "=== AsyncStream Word Count (real operator pipeline) ===\n";
    std::cout << "Pipeline: VectorSource -> FlatMap(split) -> Window(2s count) -> CollectSink\n\n";

    const char* sentences[] = {
        "the quick brown fox jumps over the lazy dog",
        "hello world from the async stream engine",
        "distributed systems are fun to build",
        "c plus plus is a powerful language",
        "stream processing enables real time analytics",
        "the quick brown fox runs fast",
        "raft consensus protocol is widely used",
        "distributed stream processing is fun",
        "building a stream engine from scratch",
        "hello from the window operator"
    };

    // Event-time replay: emit 30 sentences with timestamps 3s in the past so the
    // 2s window closes immediately and the demo is fast and deterministic.
    std::vector<Record> data;
    auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    for (int i = 0; i < 30; i++) {
        data.emplace_back("sentence", sentences[i % 10], now - 3000);
    }

    // Wire stages: each operator reads from its own input buffer (Input());
    // the upstream pushes directly into the downstream operator's buffer.
    // The sink reads from a shared buffer that the window writes into.
    VectorSource source("sentences", std::move(data));
    FlatMapOperator split("split", SplitWords());
    WindowOperator window("count", WindowOperator::WindowType::TUMBLING, 2000);
    CollectSink sink("results");
    RingBuffer sink_buf(1024);

    window.SetAggregator(CountAggregator());
    source.SetDownstreamInput(split.Input());
    split.SetDownstreamInput(window.Input());
    sink.SetUpstreamInput(&sink_buf);
    window.SetDownstreamInput(&sink_buf);

    Pipeline pipeline;
    pipeline.AddSource(&source);
    pipeline.AddOperator(&split);
    pipeline.AddOperator(&window);
    pipeline.AddSink(&sink);
    if (!pipeline.Validate()) return 1;

    pipeline.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(1200));
    pipeline.Stop();

    std::cout << "\n--- Word counts per window ---\n";
    size_t total = 0;
    for (auto& r : sink.Collected()) {
        std::cout << "  " << r.key << " " << r.value << "\n";
        total++;
    }
    std::cout << "\nDemo complete! Collected " << total << " word-window results\n";
    return 0;
}
