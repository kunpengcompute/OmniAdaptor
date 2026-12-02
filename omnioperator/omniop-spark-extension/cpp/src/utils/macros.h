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

#ifndef SPARK_THESTRAL_PLUGIN_MACROS_H
#define SPARK_THESTRAL_PLUGIN_MACROS_H

#pragma once

#include <time.h>
#include <chrono>

#define TIME_NANO_OR_RAISE(time, expr)                                                     \
    do {                                                                                   \
        auto start = std::chrono::steady_clock::now();                                     \
        (expr);                                                                            \
        auto end = std::chrono::steady_clock::now();                                       \
        time += std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count(); \
    } while (false);

#endif //SPARK_THESTRAL_PLUGIN_MACROS_H
