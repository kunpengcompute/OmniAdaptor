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

#ifndef SPARK_THESTRAL_PLUGIN_BINARYLOCATION_H
#define SPARK_THESTRAL_PLUGIN_BINARYLOCATION_H
class VCLocation {
public:
    VCLocation(uint64_t vc_addr, uint32_t vc_len, bool isnull)
            : vc_len(vc_len), vc_addr(vc_addr), is_null(isnull) {
            }
    ~VCLocation() {
    }
    uint32_t get_vc_len() {
        return vc_len;
    }

    uint64_t get_vc_addr() {
        return vc_addr;
    }

    bool get_is_null() {
        return is_null;
    }

public:
    uint32_t vc_len;
    uint64_t vc_addr;
    bool is_null;
};

class VCBatchInfo {
public:
    VCBatchInfo(uint32_t vcb_capacity) {
        this->vc_list.reserve(vcb_capacity);
        this->vcb_capacity =  vcb_capacity;
        this->vcb_total_len = 0;
    }

    ~VCBatchInfo() {
        vc_list.clear();
    }

    uint32_t getVcbCapacity() {
        return vcb_capacity;
    }

    uint32_t getVcbTotalLen() {
        return vcb_total_len;
    }

    std::vector<VCLocation> &getVcList() {
        return vc_list;
    }

    bool hasNull() const {
        return hasNullFlag;
    }

    void SetNullFlag(bool hasNull) {
        hasNullFlag = hasNull;
    }

public:
    uint32_t vcb_capacity;
    uint32_t vcb_total_len;
    std::vector<VCLocation> vc_list;
    bool hasNullFlag = false;

};
#endif //SPARK_THESTRAL_PLUGIN_BINARYLOCATION_H
