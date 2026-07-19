#include "asyncstream/operator/source.h"
#include "asyncstream/operator/sink.h"
#include "asyncstream/core/pipeline.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <cstdlib>
#include <random>
#include <unordered_map>
#include <vector>

using namespace asyncstream;

int main() {
    std::cout << "=== AsyncStream Sensor Avg Demo ===\n";

    RingBuffer result_buf(1024);
    CollectSink sink("sensor_avg");
    sink.SetUpstreamInput(&result_buf);

    std::thread sink_thr([&]() {
        while (true) {
            Record* r = nullptr;
            while (result_buf.TryPop(&r)) {
                if (r) { std::cout << "[avg] " << r->key << " " << r->value << std::endl; delete r; }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(30));
        }
    });
    sink_thr.detach();

    // Simulate 3 sensors, 15 readings each
    struct Reading { double temp; int64_t ts; };
    std::unordered_map<std::string, std::vector<Reading>> data;
    std::mt19937 rng(42);

    int64_t t0 = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();

    for (int i = 0; i < 45; i++) {
        int sensor_id = (i % 3) + 1;
        std::string key = "sensor_" + std::to_string(sensor_id);
        double temp = 20.0 + (rng() % 100) / 10.0;
        data[key].push_back({temp, t0 + i * 100LL});
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
    }

    int64_t t1 = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();

    // Compute 3-second window averages
    int64_t ws = (t0 / 3000) * 3000;
    int64_t we = ws + 3000;

    for (int w = 0; w < 3; w++) {
        ws = (t0 / 3000) * 3000 + w * 3000;
        we = ws + 3000;
        for (auto& [sensor, readings] : data) {
            double sum = 0; int cnt = 0;
            for (auto& rd : readings) {
                if (rd.ts >= ws && rd.ts < we) { sum += rd.temp; cnt++; }
            }
            if (cnt > 0) {
                char buf[64];
                snprintf(buf, sizeof(buf), "avg=%.2f n=%d window=[%lld,%lld]", sum/cnt, cnt, (long long)ws, (long long)we);
                auto* r = new Record(sensor, buf, we);
                result_buf.TryPush(r);
            }
        }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    std::cout << "\nSensor demo complete! " << sink.Count() << " window results\n";
    return 0;
}