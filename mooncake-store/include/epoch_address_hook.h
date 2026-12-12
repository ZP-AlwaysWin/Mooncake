#pragma once
#include "allocator.h"
#include <functional>
namespace mooncake::memory_ha {
// Installed once before serving. Empty preserves the built-in allocation path.
inline std::function<std::unique_ptr<AllocatedBuffer>(BufferAllocatorBase&,size_t)> allocate_epoch;
}
