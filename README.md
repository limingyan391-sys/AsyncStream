# AsyncStream — 高性能异步流处理引擎

[![Build & Test](https://github.com/limingyan391-sys/AsyncStream/actions/workflows/build.yml/badge.svg)](https://github.com/limingyan391-sys/AsyncStream/actions/workflows/build.yml)

基于 **C++20** 从零实现的轻量级流式数据处理框架：自研线程池调度算子 DAG，算子间通过无锁 SPSC RingBuffer 交换数据，信用度背压在全链路生效，支持滚动窗口聚合与迟到数据防护。

## 架构总览

```
┌──────────┐   credit gate   ┌──────────┐   credit gate   ┌──────────┐
│  Source  │ ──────────────► │ Operator │ ──────────────► │   Sink   │
│  (生产者) │   无锁SPSC队列   │ (Map/    │   无锁SPSC队列   │ (消费者)  │
└──────────┘                  │ Filter/  │                  └──────────┘
                              │ Window)  │
                              └──────────┘
   Executor worker              Executor worker              Executor worker
```

- `Pipeline::Start()` 把每个 Source/Operator/Sink 作为常驻执行任务提交到自研 `Executor` 线程池，池大小默认 = 算子总数（可配置），避免长任务互相饿死
- 每个算子独立消费自己的输入缓冲，生产者的写入受**下游 gate** 的信用额度约束（见背压一节）
- `Pipeline::Stop()` 逆序停止：Source → Operator → Sink，再 `join` 全部 worker，保证停得干净、无泄漏

## 核心技术

### Executor 线程池

互斥锁 + 条件变量 + 任务队列的线程池，线程在 `Start()` 时创建、`Stop()` 时 join 回收，提交的任务按序投递到空闲 worker：

| 特性 | 说明 |
|------|------|
| **生命周期** | `Start()` 创建并启动 worker，`Stop()` 通知退出并 join，支持幂等 |
| **自动扩容** | `Pipeline` 按阶段数自动设定池大小，避免阻塞型长任务饿死后续任务 |
| **统一调度** | Source / Operator / Sink 统一由 Pipeline 提交执行，不再各自管理线程 |

### 无锁 RingBuffer

| 特性 | 说明 |
|------|------|
| **SPSC 设计** | 单生产者、单消费者，无锁原子操作，无 CAS 竞争 |
| **原子变量** | `head_`（消费者读取）、`tail_`（生产者写入），内存序 `release/acquire` |
| **容量控制** | 固定容量（2 的幂），预留一个空位区分满与空 |
| **零拷贝** | 传递 `Record*` 指针，仅堆上分配一次，避免逐字段拷贝 |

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

### 全链路信用度背压 (Credit Backpressure)

信用 gate 挂在**每一跳的下游**：生产者发数据前先向下游 gate 取信用，消费者弹出记录后立即归还信用。因此在途数据在任意一跳都被门限住（默认 64），内存有界，不会出现“上游疯狂产、下游慢慢吞”的堆积：

```
上游生产者 ── RequestCredit() ──► 下游 gate ──► 入下游 input buffer
上游生产者 ◄── ReturnCredit() ─── 下游消费者（弹出即还）
```

```cpp
// 生产者侧（Source/Operator 统一走 Emit）
Emit(downstream_input_, downstream_gate_, new Record(...), status_);

// 消费者侧（弹出即归还信用）
if (input_->TryPop(&r)) {
    ReturnCredit(input_gate_.get());
    // ... 处理 r，完成后 delete
}
```

> 说明：v1.1 只有 Source 一段真正限流，信用无人归还，超过 64 条记录的上游会被永久卡住；v1.2 已把信用门控铺满 Source→Operator→…→Sink 全链路，并新增 >64 条回归测试。

### 算子库

| 算子 | 说明 |
|------|------|
| **Source** | 数据源基类，支持 SequenceSource（序列生成）、FileLineSource（文件读取）、VectorSource（内存回放） |
| **MapOperator** | 1:1 变换算子，支持 ToUpperCase 等内置变换，可自定义 MapFunc |
| **FlatMapOperator** | 1:N 展开算子（如分词），通过 emit 回调向下游发射多条记录 |
| **FilterOperator** | 过滤算子，支持 GreaterThan、Contains 等谓词，可自定义 FilterFunc |
| **WindowOperator** | 窗口聚合算子，支持 TUMBLING/SLIDING，Count/Sum/Avg/Concat 聚合器 |
| **Sink** | 输出算子，支持 PrintSink（标准输出打印）、CollectSink（内存收集） |

### 窗口聚合 (Window)

滚动窗口按固定窗口对齐，窗口到期自动触发聚合并向下游发射结果：

```
记录时间轴:  |---r1---r2---|---r3---r4---|---r5------|
窗口边界:    | window 1   | window 2   | window 3   |
聚合结果:    |  count=2   |  count=2   |  count=1   |
```

内存与正确性保证：

- **到期即回收**：窗口触发聚合后立即释放该 bucket 并从索引中移除，长跑流不会累积无界窗口
- **迟到防护**：到达时间晚于“已发射窗口”的记录直接丢弃并计数（`DroppedLate()`），不会二次聚合/重复发射
- 窗口对齐：`window_start = (timestamp / window_size) * window_size`

## 项目结构

```
AsyncStream/
├── CMakeLists.txt
├── README.md
├── .github/workflows/build.yml   # GitHub Actions CI
├── include/asyncstream/
│   ├── core/
│   │   ├── types.h          # Record, RingBuffer, BackpressureGate + 运行辅助函数
│   │   ├── executor.h       # 线程池执行器
│   │   └── pipeline.h       # 流水线编排（阶段注册 + 统一启停）
│   └── operator/
│       ├── source.h         # Source + SequenceSource + FileLineSource + VectorSource
│       ├── map_op.h         # Map 变换算子 + ToUpperCase
│       ├── flat_map_op.h    # FlatMap 展开算子 + SplitWords
│       ├── filter_op.h      # Filter 过滤算子 + GreaterThan/Contains
│       ├── window_op.h      # 窗口聚合算子 + Count/Sum/Avg/Concat
│       └── sink.h           # Sink + PrintSink/CollectSink
├── src/
│   ├── core/
│   │   ├── ring_buffer.cpp
│   │   ├── executor.cpp
│   │   └── pipeline.cpp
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
    └── test_all.cpp         # 13 个单元测试
```

## 快速开始

### 环境要求

- CMake >= 3.15
- MinGW-w64 GCC >= 12（C++20 支持）或 GCC >= 12 on Linux
- 零第三方依赖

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
--- Operators & Pipeline ---
  CollectSink ...   FlatMap split ...   VectorSource ...   Full-chain backpressure ... Window fire+cleanup ...
=== 13 pass, 0 fail ===
```

### 词频统计 Demo（Word Count）

真实算子流水线：`VectorSource → FlatMap(分词) → Window(2s 计数) → CollectSink`，30 个句子按事件时间回放。示例输出（行序因哈希遍历不定）：

```
=== AsyncStream Word Count (real operator pipeline) ===
Pipeline: VectorSource -> FlatMap(split) -> Window(2s count) -> CollectSink

Pipeline: 1 sources, 2 operators, 1 sinks
  building w[...,...]=3
  brown w[...,...]=6
  hello w[...,...]=6
  stream w[...,...]=12
  ...

Demo complete! Collected 42 word-window results
```

### 传感器均值 Demo（Sensor Avg）

真实算子流水线：`VectorSource → Window(3s 均值) → CollectSink`，3 个传感器 × 45 次采样，按事件时间回放（时间基准对齐到窗口边界，输出可复现）：

```
=== AsyncStream Sensor Avg (real operator pipeline) ===
Pipeline: VectorSource -> Window(3s avg) -> CollectSink

Pipeline: 1 sources, 1 operators, 1 sinks
  [avg] sensor_1 w[...,...]=avg=23.40 n=7
  [avg] sensor_1 w[...,...]=avg=25.89 n=8
  [avg] sensor_2 w[...,...]=avg=23.86 n=7
  ...

Sensor demo complete! 6 window results
```

## 设计要点

### 线程模型与停止顺序

- 每个阶段由 Executor 的一个 worker 线程执行其常驻循环，阶段间数据全部走无锁队列，无共享可变状态
- `Start()`：先启动池 → 按 Sink → Operator → Source 提交（消费者先就绪，避免数据堆积）
- `Stop()`：先停 Source → 再停 Operator → 再停 Sink，最后 join 池内全部 worker

### 全链路背压不变量

每一跳的“在途记录数 ≤ gate 信用上限”。信用在 `pop` 时归还，因此即使上游远快于下游，也只会在 gate 处等待而不是无限堆积内存；测试 `Full-chain backpressure` 用 300 条 > 64 信用上限的数据验证整条链路不丢数。

## 版本历史

| 版本 | 日期 | 说明 |
|------|------|------|
| v1.0 | 2026-07 | 初始版本：RingBuffer + 背压 + 算子链 + 窗口聚合 + 双 Demo |
| v1.1 | 2026-08 | 新增 FlatMapOperator/VectorSource/AvgAggregator 与 StreamOperator 基类，Demo 改为真实算子流水线，修复窗口分桶聚合 |
| v1.2 | 2026-09 | 修复 Executor 生命周期 bug 并接入 Pipeline 统一调度；背压全链路打通（信用随消费归还）；窗口到期回收 + 迟到丢弃；新增回归测试与 GitHub Actions CI |

## License

MIT