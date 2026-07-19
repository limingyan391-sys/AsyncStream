#include "../../include/asyncstream/core/types.h"
#include <cstring>

namespace asyncstream {

RingBuffer::RingBuffer(size_t capacity)
    : capacity_(capacity), slots_(std::make_unique<Record*[]>(capacity)) {
    for (size_t i = 0; i < capacity; i++) slots_[i] = nullptr;
}

RingBuffer::~RingBuffer() {
    Record* r = nullptr;
    while (TryPop(&r)) { if (r) { delete r; } }
}

bool RingBuffer::TryPush(Record* record) {
    size_t h = head_.load(std::memory_order_relaxed);
    size_t t = tail_.load(std::memory_order_acquire);
    if ((t + 1) % capacity_ == h) return false; // full
    slots_[t] = record;
    tail_.store((t + 1) % capacity_, std::memory_order_release);
    return true;
}

bool RingBuffer::TryPop(Record** record) {
    size_t h = head_.load(std::memory_order_relaxed);
    size_t t = tail_.load(std::memory_order_acquire);
    if (h == t) return false; // empty
    *record = slots_[h];
    slots_[h] = nullptr;
    head_.store((h + 1) % capacity_, std::memory_order_release);
    return true;
}

size_t RingBuffer::Size() const {
    size_t h = head_.load(std::memory_order_acquire);
    size_t t = tail_.load(std::memory_order_acquire);
    if (t >= h) return t - h;
    return capacity_ - h + t;
}

bool RingBuffer::Empty() const {
    return head_.load() == tail_.load();
}

} // namespace asyncstream