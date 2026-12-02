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

#ifndef COM_HUAWEI_QINWEI_JDFLINKWORDCOUNT_LAMBDA_MAIN_ECCF3286_2_ORG_APACHE_FLINK_API_COMMON_FUNCTIONS_MAPFUNCTION_H
#define COM_HUAWEI_QINWEI_JDFLINKWORDCOUNT_LAMBDA_MAIN_ECCF3286_2_ORG_APACHE_FLINK_API_COMMON_FUNCTIONS_MAPFUNCTION_H

#include "basictypes/ClassRegistry.h"
#include "basictypes/Object.h"
#include "basictypes/String.h"
#include "basictypes/StringBuilder.h"
#include "basictypes/StringConstant.h"
#include "basictypes/Tuple2.h"
#include "functions/MapFunction.h"
#include "nlohmann/json.hpp"


class com_huawei_qinwei_JDFlinkWordCount_lambda_main_eccf3286_2_org_apache_flink_api_common_functions_MapFunction : public MapFunction<Object> {
public:
    com_huawei_qinwei_JDFlinkWordCount_lambda_main_eccf3286_2_org_apache_flink_api_common_functions_MapFunction() = default;
    ~com_huawei_qinwei_JDFlinkWordCount_lambda_main_eccf3286_2_org_apache_flink_api_common_functions_MapFunction();
    Object *map(Object *obj) override;
    com_huawei_qinwei_JDFlinkWordCount_lambda_main_eccf3286_2_org_apache_flink_api_common_functions_MapFunction(nlohmann::json jsonObj);
private:
    std::string output;
    String* result;
};

#endif
