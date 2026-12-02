/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * OmniAdaptor is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan
 * PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *         http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
 * KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#ifndef CPP_BUFFER_H
#define CPP_BUFFER_H

#include <cstring>
#include <vector>
#include <chrono>
#include <memory>
#include <list>
#include <vector/vector_common.h>

class Buffer {
public:
    Buffer(uint8_t* data, int64_t size, int64_t capacity, bool isOmniAllocated = true)
            : data_(data),
            size_(size),
            capacity_(capacity),
            allocatedByOmni(isOmniAllocated) {
    }

    ~Buffer() {
        if (allocatedByOmni && not releaseFlag) {
            auto *allocator = omniruntime::mem::Allocator::GetAllocator();
            allocator->Free(data_, capacity_);
        }
    }

    void SetReleaseFlag() {
        releaseFlag = true;
    }

public:
    uint8_t * data_;
    int64_t size_;
    int64_t capacity_;
    bool allocatedByOmni = true;
    bool releaseFlag = false;
};

#endif //CPP_BUFFER_H
