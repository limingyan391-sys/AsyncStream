# AsyncStream — 高性能异步流处理引擎

[![Build & Test](https://github.com/limingyan391-sys/AsyncStream/actions/workflows/build.yml/badge.svg)](https://github.com/limingyan391-sys/AsyncStream/actions/workflows/build.yml)

基于 **C++20** 从零实现的轻量级流式数据处理框架，支持算子链 DAG 编排、无锁 RingBuffer 数据交换、基于信用度的背压控制与滚动窗口聚合。

## 架构总览

```
┌──────────┐    RingBuffer    ┌──────────┐    RingBuffer    ┌──────────┐
│  Source  │ ──────────────►  │ Operator │ ──────────────►  │   Sink   │
│  (生产者) │   无锁SPSC队列   │ (Map/    │   无锁SPSC队列   │ (消费者)  │
└──────────┘                  │ Filter/  │                  └──────────┘
                              │ Window)  │
                              └──────────┘
    线程1                         线程N                      线程N+1
```

每个算子运行在独立线程中，算子之间通过无锁单生产者单消费者（SPSC）环形缓冲区连接，背压机制防止数据堆积。

## 核心技术

### 无锁 RingBuffer

| 特性 | 说明 |
|------|------|
| **SPSC 设计** | 单生产者、单消费者，无锁原子操作，无 CAS 竞争 |
| **原子变量** | `head_`（消费者读取）、`tail_`（生产者写入），内存序 `memory_order_release/acquire` |
| **容量控制** | 固定容量（2 的幂），预留一个空位区分满与空 |
| **零拷贝** | 传递 `Record*` 指针，避免数据拷贝 |

```cpp
bool RingBuffer::TryPush(Record* record) {
    size_t h = head_.load(std::memory_order_relaxed);
    size_t t = tail_.load(std::memory_order_acquire);
    if ((t + 1) % capacity_ == h) return false; // full
    slots_[t] = record;
    tail_.store((t + 1) % capacity_, std::memory_order_release);
    return true;
}
```

### 背压控制 (Backpressure)

基于信用度（Credit）的流控机制：

```
上游算子 ─── 请求信用度 ──► 下游算子
上游算子 ◄─── 返还信用度 ─── 下游算子
```

- 每个下游算子持有信用度池，初始值 = 最大并行度
- 上游算子获取信用后发送数据，无信用时等待
- 下游算子消费完成后返还信用
- 防止内存无限堆积，形成自然反压

```cpp
class BackpressureGate {
    std::atomic<int> credits_;
public:
    bool RequestCredit() { /* CAS 减少信用 */ }
    void ReturnCredit()  { /* CAS 增加信用 */ }
};
```

### 算子库

| 算子 | 说明 |
|------|------|
| **Source** | 数据源基类，支持 SequenceSource（序列生成）、FileLineSource（文件读取）、VectorSource（内存回放） |
| **MapOperator** | 1:1 变换算子，支持 ToUpperCase 等内置变换，可自定义 MapFunc |
| **FlatMapOperator** | 1:N 展开算子（如分词），通过 emit 回调向下游发射多条记录 |
| **FilterOperator** | 过滤算子，支持 GreaterThan、Contains 等谓词，可自定义 FilterFunc |
| **WindowOperator** | 窗口聚合算子，支持 TUMBLING（滚动窗口），Count/Sum/Avg/Concat 聚合器 |
| **Sink** | 输出算子，支持 PrintSink（标准输出打印）、CollectSink（内存收集） |

所有中间算子继承公共接口 `StreamOperator`（`Run()`/`Stop()`），通过 `Pipeline::AddOperator()` 注册，由 Pipeline 统一启动与停止。

### 窗口聚合 (Window)

滚动窗口按固定时间窗口对齐，窗口到期后自动触发聚合计算并向下游发射结果：

```
记录时间轴:  |---r1---r2---|---r3---r4---|---r5------|
窗口边界:    | window 1   | window 2   | window 3   |
聚合结果:    |  count=2   |  count=2   |  count=1   |
```

## 项目结构

```
AsyncStream/
├── CMakeLists.txt
├── README.md
├── include/asyncstream/
│   ├── core/
│   │   ├── types.h          # Record, RingBuffer, BackpressureGate 核心类型
│   │   ├── backpressure.h   # 背压控制（inline，定义移至 types.h）
│   │   ├── executor.h       # 线程池执行器
│   │   └── pipeline.h       # 流水线编排
│   └── operator/
│       ├── source.h         # 数据源基类 + SequenceSource + FileLineSource + VectorSource
│       ├── map_op.h         # Map 变换算子 + ToUpperCase
│       ├── flat_map_op.h    # FlatMap 展开算子 + SplitWords
│       ├── filter_op.h      # Filter 过滤算子 + GreaterThan/Contains
│       ├── window_op.h      # 窗口聚合算子 + Count/Sum/Avg/Concat
│       └── sink.h           # 输出算子 + PrintSink/CollectSink
├── src/
│   ├── core/
│   │   ├── ring_buffer.cpp  # 无锁环形缓冲区实现
│   │   ├── executor.cpp     # 线程池实现
│   │   └── pipeline.cpp     # 流水线实现
│   └── operator/
│       ├── source.cpp
│       ├── map_op.cpp
│       ├── flat_map_op.cpp
│       ├── filter_op.cpp
│       ├── window_op.cpp
│       └── sink.cpp
├── examples/
│   ├── word_count.cpp       # 实时词频统计 Demo
│   └── sensor_avg.cpp       # 多传感器均值 Demo
└── tests/
    └── test_all.cpp         # 12 个单元测试
```

## 快速开始

### 环境要求

- CMake >= 3.15
- MinGW-w64 GCC >= 12（C++20 支持）
- Windows

### 构建

```bash
mkdir build && cd build
cmake .. -G "MinGW Makefiles"
cmake --build .
```

### 运行测试

```bash
build\test_all.exe
```

预期输出：
```
=== AsyncStream Tests ===

--- Core ---
  RingBuffer push/pop ...   RingBuffer full ...   Backpressure ...
--- Functions ---
  Map upper ...   Filter by length ...   CountAgg ...   SumAgg ...   AvgAgg ...
--- Operators ---
  CollectSink ...   WindowOperation ...   FlatMap split ...   VectorSource ...
=== 12 pass, 0 fail ===
```

### 词频统计 Demo（Word Count）

真实算子流水线：`VectorSource → FlatMap(分词) → Window(2s 计数) → CollectSink`，生成 30 个句子、按事件时间回放，2 秒滚动窗口统计词频：

```bash
build\word_count.exe
```

预期输出片段：
```
=== AsyncStream Word Count (real operator pipeline) ===
Pipeline: VectorSource -> FlatMap(split) -> Window(2s count) -> CollectSink

--- Word counts per window ---
  the w[...,...]=15
  stream w[...,...]=12
  from w[...,...]=9
  is w[...,...]=9
  brown w[...,...]=6
  distributed w[...,...]=6
  ...

Demo complete! Collected 42 word-window results
```

### 传感器均值 Demo（Sensor Avg）

真实算子流水线：`VectorSource → Window(3s 均值) → CollectSink`，3 个传感器 × 45 次采样，按事件时间回放，3 秒滚动窗口计算温度均值：

```bash
build\sensor_avg.exe
```

预期输出片段：
```
=== AsyncStream Sensor Avg (real operator pipeline) ===
Pipeline: VectorSource -> Window(3s avg) -> CollectSink

--- 3-second average per sensor ---
  [avg] sensor_1 w[...,...]=avg=24.20 n=6
  [avg] sensor_2 w[...,...]=avg=26.70 n=6
  [avg] sensor_3 w[...,...]=avg=27.60 n=5
  ...

Sensor demo complete! 6 window results
```

## 设计要点

### 算子连接机制

算子通过共享 RingBuffer 连接。Source 将 `Record*` 推入下游算子的 Input RingBuffer，各算子在独立线程中消费、处理、转发：

```
Source::Run():     while(hasData) { Record r = next(); downstream_input_->push(r); }
Operator::Run():   while(running) { input_->pop(r); r = process(r); downstream_input_->push(r); }
Sink::Run():      while(running) { input_->pop(r); consume(r); }
```

### 窗口对齐算法

```
window_start = (timestamp / window_size) * window_size
window_end   = window_start + window_size
```

时间戳 5500ms、窗口大小 2000ms → 窗口 [4000, 6000)

## 版本历史

| 版本 | 日期 | 说明 |
|------|------|------|
| v1.0 | 2026-07 | 初始版本：RingBuffer + 背压 + 算子链 + 窗口聚合 + 双 Demo |
| v1.1 | 2026-08 | 新增 FlatMapOperator/VectorSource/AvgAggregator 与 StreamOperator 基类，Demo 改为真实算子流水线，修复窗口分桶聚合 |

## License

MIT
