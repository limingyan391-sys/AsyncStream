# AsyncStream — 高性能异步流处理引擎

基于 **C++20** 实现的轻量级流式数据处理框架，支持算子链编排、环形缓冲区、背压控制与窗口聚合。

## 架构

```
数据源 (Source) → [RingBuffer] → Map/Filter/Window → [RingBuffer] → Sink
   线程1                             线程N                             线程N+1
```

算子之间通过无锁 SPSC RingBuffer 连接，每个算子独立线程运行，背压机制防止数据堆积。

## 核心技术

| 模块 | 说明 |
|------|------|
| **RingBuffer** | 无锁单生产者单消费者环形缓冲区，原子变量 head/tail 无等待操作 |
| **BackpressureGate** | 基于信用度的背压控制，上游算子获取信用后发送，下游返还信用 |
| **Source** | 数据源算子，支持 SequenceSource、FileLineSource 和自定义 Source |
| **Sink** | 输出算子，支持 PrintSink（打印）、CollectSink（收集） |
| **WindowOperator** | 滚动窗口聚合，支持 Count、Sum、Concat 聚合器，可自定义 |

## 项目结构

```
AsyncStream/
├── include/asyncstream/
│   ├── core/       types.h, backpressure.h, executor.h, pipeline.h
│   └── operator/   source.h, map_op.h, filter_op.h, window_op.h, sink.h
├── src/
│   ├── core/       ring_buffer.cpp, executor.cpp, pipeline.cpp
│   └── operator/   source.cpp, map_op.cpp, filter_op.cpp, window_op.cpp, sink.cpp
├── examples/
│   ├── word_count.cpp    # 词频统计 Demo（30 句子 → 窗口计数）
│   └── sensor_avg.cpp    # 传感器均值 Demo（3 传感器 → 窗口平均）
└── tests/
    └── test_all.cpp      # 9 个单元测试
```

## 构建

```bash
mkdir build && cd build
cmake .. -G "MinGW Makefiles"
cmake --build .
```

## 运行

```bash
build\test_all.exe           # 9 个测试全部通过
build\word_count.exe         # 词频统计 Demo
build\sensor_avg.exe         # 传感器均值 Demo
```

## License

MIT