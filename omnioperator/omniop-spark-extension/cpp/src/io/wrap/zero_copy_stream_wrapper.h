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

#ifndef ZERO_COPY_STREAM_WRAPPER_HH
#define ZERO_COPY_STREAM_WRAPPER_HH

#include "../Adaptor.hh"

#if defined(__GNUC__) || defined(__clang__)
  DIAGNOSTIC_IGNORE("-Wdeprecated")
  DIAGNOSTIC_IGNORE("-Wpadded")
  DIAGNOSTIC_IGNORE("-Wunused-parameter")
#endif

#ifdef __clang__
  DIAGNOSTIC_IGNORE("-Wreserved-id-macro")
#endif

#include <google/protobuf/io/zero_copy_stream.h>

#endif
