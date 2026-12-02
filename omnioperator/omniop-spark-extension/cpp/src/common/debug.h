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

#include <chrono>
#include <stdexcept>
#include "../../config.h"
#include "util/global_log.h"

#ifdef TRACE_RUNTIME
#define LogsTrace(format, ...)                                                                       \
    do {                                                                                             \
        printf("[TRACE][%s][%s][%d]:" format "\n", __FILE__, __FUNCTION__, __LINE__, ##__VA_ARGS__); \
    } while (0)
#else
#define LogsTrace(format, ...)
#endif

#if defined(TRACE_RUNTIME) || defined(DEBUG_RUNTIME)
#define LogsDebug(format, ...)                                                                       \
    do {                                                                                             \
        if (static_cast<int>(LogType::LOG_DEBUG) >= GetLogLevel()) {                                 \
            char logBuf[GLOBAL_LOG_BUF_SIZE];                                                        \
            LogsInfoVargMacro(logBuf, format, ##__VA_ARGS__);                                        \
            std::string logString(logBuf);                                                           \
            Log(logString, LogType::LOG_DEBUG);                                                      \
        }                                                                                            \
    } while (0)
#else
#define LogsDebug(format, ...)
#endif

#define LogsInfo(format, ...)                                                                        \
    do {                                                                                             \
        if (static_cast<int>(LogType::LOG_INFO) >= GetLogLevel()) {                                  \
            char logBuf[GLOBAL_LOG_BUF_SIZE];                                                        \
            LogsInfoVargMacro(logBuf, format, ##__VA_ARGS__);                                        \
            std::string logString(logBuf);                                                           \
            Log(logString, LogType::LOG_INFO);                                                       \
        }                                                                                            \
    } while (0)

#define LogsWarn(format, ...)                                                                        \
    do {                                                                                             \
        if (static_cast<int>(LogType::LOG_WARN) >= GetLogLevel()) {                                  \
            char logBuf[GLOBAL_LOG_BUF_SIZE];                                                        \
            LogsInfoVargMacro(logBuf, format, ##__VA_ARGS__);                                        \
            std::string logString(logBuf);                                                           \
            Log(logString, LogType::LOG_WARN);                                                       \
        }                                                                                            \
    } while (0)

#define LogsError(format, ...)                                                                       \
    do {                                                                                             \
        if (static_cast<int>(LogType::LOG_ERROR) >= GetLogLevel()) {                                 \
            char logBuf[GLOBAL_LOG_BUF_SIZE];                                                        \
            LogsInfoVargMacro(logBuf, format, ##__VA_ARGS__);                                        \
            std::string logString(logBuf);                                                           \
            Log(logString, LogType::LOG_ERROR);                                                      \
        }                                                                                            \
    } while (0)
