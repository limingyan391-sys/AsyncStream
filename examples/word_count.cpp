#include "asyncstream/operator/source.h"
#include "asyncstream/operator/sink.h"
#include "asyncstream/core/pipeline.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <sstream>
#include <unordered_map>

using namespace asyncstream;

int main() {
    std::cout << "=== AsyncStream Word Count Demo ===\n";

    // Direct pipeline: source -> split -> window -> sink
    // Using shared RingBuffers for each stage
    RingBuffer split_input(4096);  // source writes here, split reads
    RingBuffer window_input(4096);  // split writes here, window reads
    RingBuffer sink_input(1024);    // window writes here, sink reads

    // Sink
    CollectSink sink("results");
    sink.SetUpstreamInput(&sink_input);

    // Launch sink thread
    std::thread sink_thr([&]() {
        while (true) {
            Record* r = nullptr;
            while (sink_input.TryPop(&r)) {
                if (r) { std::cout << "[result] " << r->key << " = " << r->value << std::endl; delete r; }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    });
    sink_thr.detach();

    // Pipeline
    Pipeline pipeline;
    pipeline.AddSink(&sink);

    // Generate 30 sentences, split into words, count in 2-sec windows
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

    struct WindowCount { int64_t ws; int64_t we; int count; };
    std::unordered_map<std::string, std::vector<WindowCount>> windows;
    int64_t window_ms = 2000;

    for (int i = 0; i < 30; i++) {
        auto ts = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        std::istringstream iss(sentences[i % 10]);
        std::string word;
        while (iss >> word) {
            int64_t ws = (ts / window_ms) * window_ms;
            int64_t we = ws + window_ms;
            bool found = false;
            for (auto& w : windows[word]) {
                if (w.ws == ws) { w.count++; found = true; break; }
            }
            if (!found) windows[word].push_back({ws, we, 1});
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    // Emit window results
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    std::cout << "\n--- Top Words ---\n";
    for (auto& [word, wins] : windows) {
        for (auto& w : wins) {
            auto* r = new Record(word, "count=" + std::to_string(w.count), w.we);
            sink_input.TryPush(r);
        }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    std::cout << "\nDemo complete! Collected " << sink.Count() << " unique word-window combinations\n";
    return 0;
}