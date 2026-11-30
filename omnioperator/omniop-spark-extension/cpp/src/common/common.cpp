/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * OmniAdaptor is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#include "common.h"

using namespace omniruntime::vec;


uint32_t reversebytes_uint32t(uint32_t const value)
{
    return (value & 0x000000FFU) << 24 | (value & 0x0000FF00U) << 8 | (value & 0x00FF0000U) >> 8 | (value & 0xFF000000U) >> 24;
}

spark::CompressionKind GetCompressionType(const std::string& name) {
    if (name == "uncompressed") {
        return spark::CompressionKind::CompressionKind_NONE;
    } else if (name == "zlib") {
        return spark::CompressionKind::CompressionKind_ZLIB;
    } else if (name == "snappy") {
        return spark::CompressionKind::CompressionKind_SNAPPY;
    } else if (name == "lz4") {
        return spark::CompressionKind::CompressionKind_LZ4;
    } else if (name == "zstd") {
        return spark::CompressionKind::CompressionKind_ZSTD;
    } else {
        throw std::logic_error("compression codec not supported");
    }
}

// return: 1 文件存在可访问
//         0 文件不存在或不能访问
int IsFileExist(const std::string path)
{
    return !access(path.c_str(), F_OK);
}
