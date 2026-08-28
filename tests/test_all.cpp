#include "asyncstream/core/types.h"
#include "asyncstream/operator/source.h"
#include "asyncstream/operator/flat_map_op.h"
#include "asyncstream/operator/map_op.h"
#include "asyncstream/operator/filter_op.h"
#include "asyncstream/operator/sink.h"
#include "asyncstream/operator/window_op.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <cstdlib>

static int t_pass = 0, t_fail = 0;
#define CHECK(c, m) do { if (!(c)) { std::cout << "FAIL: " << m << std::endl; t_fail++; return; } } while(0)
#define TEST(n) std::cout << "  " << n << " ... "

using namespace asyncstream;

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

void test_window_align() {
    TEST("WindowOperation");
    WindowOperator w("test", WindowOperator::WindowType::TUMBLING, 1000);
    RingBuffer input(1024);
    // Push a record
    input.TryPush(new Record("k","v",500));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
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

void test_avg_agg() {
    TEST("AvgAgg");
    auto f = AvgAggregator();
    CHECK(f({{"a","10",0},{"a","20",0},{"a","30",0}}).find("avg=20.00") != std::string::npos, "avg");
    t_pass++;
}

int main() {
    std::cout << "=== AsyncStream Tests ===\n";
    std::cout << "\n--- Core ---\n";
    test_ring_buffer(); test_ring_buffer_full(); test_backpressure();
    std::cout << "\n--- Functions ---\n";
    test_map_upper(); test_filter_by_length(); test_count_agg(); test_sum_agg(); test_avg_agg();
    std::cout << "\n--- Operators ---\n";
    test_collect_sink(); test_window_align(); test_flatmap_split(); test_vector_source();
    std::cout << "\n=== " << t_pass << " pass, " << t_fail << " fail ===\n";
    return t_fail > 0 ? 1 : 0;
}
