#include "asyncstream/core/types.h"
#include "asyncstream/core/pipeline.h"
#include "asyncstream/operator/source.h"
#include "asyncstream/operator/flat_map_op.h"
#include "asyncstream/operator/map_op.h"
#include "asyncstream/operator/filter_op.h"
#include "asyncstream/operator/sink.h"
#include "asyncstream/operator/window_op.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>
#include <string>

static int t_pass = 0, t_fail = 0;
#define CHECK(c, m) do { if (!(c)) { std::cout << "FAIL: " << m << std::endl; t_fail++; return; } } while(0)
#define TEST(n) std::cout << "  " << n << " ... "

using namespace asyncstream;

static TimestampMs WallMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

void test_ring_buffer() {
    TEST("RingBuffer push/pop");
    RingBuffer buf(8);
    CHECK(buf.TryPush(new Record("k1","v1",100)), "push1");
    CHECK(buf.TryPush(new Record("k2","v2",200)), "push2");
    CHECK(buf.Size() == 2, "size2");
    Record* r = nullptr;
    CHECK(buf.TryPop(&r), "pop1"); CHECK(r->key=="k1","k1"); delete r;
    CHECK(buf.TryPop(&r), "pop2"); CHECK(r->key=="k2","k2"); delete r;
    CHECK(buf.Empty(), "empty");
    t_pass++;
}

void test_ring_buffer_full() {
    TEST("RingBuffer full");
    RingBuffer buf(4);
    CHECK(buf.TryPush(new Record("k","v",0)), "p1");
    CHECK(buf.TryPush(new Record("k","v",0)), "p2");
    CHECK(buf.TryPush(new Record("k","v",0)), "p3");
    CHECK(!buf.TryPush(new Record("k","v",0)), "full");
    Record* r = nullptr; CHECK(buf.TryPop(&r), "pop"); delete r;
    CHECK(buf.TryPush(new Record("k","v",0)), "push after pop");
    t_pass++;
}

void test_backpressure() {
    TEST("Backpressure");
    BackpressureGate bp(5);
    CHECK(bp.Available()==5,"init5");
    CHECK(bp.RequestCredit(),"c1"); CHECK(bp.RequestCredit(),"c2"); CHECK(bp.RequestCredit(),"c3");
    CHECK(bp.RequestCredit(),"c4"); CHECK(bp.RequestCredit(),"c5");
    CHECK(bp.Available()==0,"empty"); CHECK(!bp.RequestCredit(),"blocked");
    bp.ReturnCredit(); CHECK(bp.Available()==1,"+1");
    t_pass++;
}

void test_collect_sink() {
    TEST("CollectSink");
    CollectSink sink("t");
    sink.Consume({"k1","v1",0}); sink.Consume({"k2","v2",0});
    CHECK(sink.Count()==2,"2"); CHECK(sink.Collected()[0].key=="k1","k1");
    t_pass++;
}

void test_map_upper() {
    TEST("Map upper");
    auto f = ToUpperCase();
    Record in("k","hello",0), out; f(in,out);
    CHECK(out.value=="HELLO","upper");
    t_pass++;
}

void test_filter_by_length() {
    TEST("Filter by length");
    auto f = GreaterThan(3);
    CHECK(f({"k","hello",0}),"hello"); CHECK(!f({"k","abc",0}),"abc");
    t_pass++;
}

void test_count_agg() {
    TEST("CountAgg");
    auto f = CountAggregator();
    CHECK(f({{"a","1",0},{"a","2",0}})=="2","2");
    t_pass++;
}

void test_sum_agg() {
    TEST("SumAgg");
    auto f = SumAggregator();
    CHECK(f({{"a","10",0},{"a","20",0},{"a","30",0}})=="60","60");
    t_pass++;
}

void test_avg_agg() {
    TEST("AvgAgg");
    auto f = AvgAggregator();
    CHECK(f({{"a","10",0},{"a","20",0},{"a","30",0}}).find("avg=20.00") != std::string::npos, "avg");
    t_pass++;
}

void test_flatmap_split() {
    TEST("FlatMap split");
    int emitted = 0;
    SplitWords()(Record("k", "the quick fox", 0), [&](Record&&) { emitted++; });
    CHECK(emitted == 3, "3 words");
    t_pass++;
}

void test_vector_source() {
    TEST("VectorSource");
    std::vector<Record> rs;
    rs.emplace_back("a", "1", 0);
    rs.emplace_back("b", "2", 1);
    VectorSource src("t", std::move(rs));
    Record r;
    CHECK(src.Next(r) && r.key == "a", "a");
    CHECK(src.Next(r) && r.key == "b", "b");
    CHECK(!src.Next(r), "end");
    t_pass++;
}

// 300 records > the 64-credit gate of every hop. Regression: before the
// full-chain credit wiring, no consumer returned credits and the source
// stalled after 64 records, silently dropping the rest.
void test_pipeline_throughput() {
    TEST("Full-chain backpressure");
    std::vector<Record> data;
    for (int i = 0; i < 300; i++) data.emplace_back("k", "v" + std::to_string(i), i);
    VectorSource src("s", std::move(data));
    MapOperator map("upper", ToUpperCase());
    FilterOperator filter("len", GreaterThan(0));
    CollectSink sink("out");
    RingBuffer out_buf(1024);

    src.SetDownstreamInput(map.Input(), map.InputGate());
    map.SetDownstreamInput(filter.Input(), filter.InputGate());
    sink.SetUpstreamInput(&out_buf);
    filter.SetDownstreamInput(&out_buf, sink.InputGate());

    Pipeline pipeline;
    pipeline.AddSource(&src);
    pipeline.AddOperator(&map);
    pipeline.AddOperator(&filter);
    pipeline.AddSink(&sink);
    CHECK(pipeline.Validate(), "validate");
    pipeline.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    pipeline.Stop();

    CHECK(sink.Count() == 300, "all 300 records arrived");
    if (sink.Count() > 0) CHECK(sink.Collected()[0].value[0] == 'V', "map applied");
    t_pass++;
}

// Window must fire exactly once, release its bucket afterwards (no unbounded
// growth) and drop records that arrive after their window was already emitted.
void test_window_fire_cleanup() {
    TEST("Window fire+cleanup");
    TimestampMs now = WallMs();
    std::vector<Record> data;
    data.emplace_back("k", "a", now - 500);
    data.emplace_back("k", "b", now - 500);

    WindowOperator window("w", WindowOperator::WindowType::TUMBLING, 200);
    window.SetAggregator(CountAggregator());
    VectorSource src("s", std::move(data));
    CollectSink sink("out");
    RingBuffer out_buf(64);

    src.SetDownstreamInput(window.Input(), window.InputGate());
    sink.SetUpstreamInput(&out_buf);
    window.SetDownstreamInput(&out_buf, sink.InputGate());

    Pipeline pipeline;
    pipeline.AddSource(&src);
    pipeline.AddOperator(&window);
    pipeline.AddSink(&sink);
    CHECK(pipeline.Validate(), "validate");
    pipeline.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // Late record for the already-emitted window: must be dropped, never
    // double-counted or re-fired.
    window.Input()->TryPush(new Record("k", "late", now - 500));
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    pipeline.Stop();

    CHECK(sink.Count() == 1, "fired exactly once");
    CHECK(sink.Count() > 0 && sink.Collected()[0].value.find("=2") != std::string::npos, "count=2");
    CHECK(window.WindowCount() == 0, "bucket reclaimed");
    CHECK(window.DroppedLate() >= 1, "late dropped");
    t_pass++;
}

int main() {
    std::cout << "=== AsyncStream Tests ===\n";
    std::cout << "\n--- Core ---\n";
    test_ring_buffer(); test_ring_buffer_full(); test_backpressure();
    std::cout << "\n--- Functions ---\n";
    test_map_upper(); test_filter_by_length(); test_count_agg(); test_sum_agg(); test_avg_agg();
    std::cout << "\n--- Operators & Pipeline ---\n";
    test_collect_sink(); test_flatmap_split(); test_vector_source();
    test_pipeline_throughput(); test_window_fire_cleanup();
    std::cout << "\n=== " << t_pass << " pass, " << t_fail << " fail ===\n";
    return t_fail > 0 ? 1 : 0;
}