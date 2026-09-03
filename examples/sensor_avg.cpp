#include "asyncstream/operator/source.h"
#include "asyncstream/operator/window_op.h"
#include "asyncstream/operator/sink.h"
#include "asyncstream/core/pipeline.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <cstdio>
#include <random>
#include <vector>

using namespace asyncstream;

int main() {
    std::cout << "=== AsyncStream Sensor Avg (real operator pipeline) ===\n";
    std::cout << "Pipeline: VectorSource -> Window(3s avg) -> CollectSink\n\n";

    // Simulate 3 sensors, 45 readings, 100ms apart. Event-time timestamps are
    // placed in the past so the 3s windows close immediately on startup.
    std::vector<Record> data;
    std::mt19937 rng(42);
    auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    now -= now % 3000LL; // align to the 3s window boundary for a deterministic demo
    for (int i = 0; i < 45; i++) {
        int sensor_id = (i % 3) + 1;
        double temp = 20.0 + (rng() % 100) / 10.0;
        char buf[16];
        snprintf(buf, sizeof(buf), "%.1f", temp);
        data.emplace_back("sensor_" + std::to_string(sensor_id), buf, now - 8000 + i * 100LL);
    }

    VectorSource source("sensors", std::move(data));
    WindowOperator window("avg", WindowOperator::WindowType::TUMBLING, 3000);
    CollectSink sink("results");
    RingBuffer sink_buf(1024);

    window.SetAggregator(AvgAggregator());
    source.SetDownstreamInput(window.Input(), window.InputGate());
    sink.SetUpstreamInput(&sink_buf);
    window.SetDownstreamInput(&sink_buf, sink.InputGate());

    Pipeline pipeline;
    pipeline.AddSource(&source);
    pipeline.AddOperator(&window);
    pipeline.AddSink(&sink);
    if (!pipeline.Validate()) return 1;

    pipeline.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(1200));
    pipeline.Stop();

    std::cout << "\n--- 3-second average per sensor ---\n";
    for (auto& r : sink.Collected()) {
        std::cout << "  [avg] " << r.key << " " << r.value << "\n";
    }
    std::cout << "\nSensor demo complete! " << sink.Count() << " window results\n";
    return 0;
}