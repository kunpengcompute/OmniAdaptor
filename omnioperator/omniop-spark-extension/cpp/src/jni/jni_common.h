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

#ifndef THESTRAL_PLUGIN_MASTER_JNI_COMMON_H
#define THESTRAL_PLUGIN_MASTER_JNI_COMMON_H

#include <jni.h>
#include "common/common.h"

spark::CompressionKind GetCompressionType(JNIEnv* env, jstring codec_jstr);

jclass CreateGlobalClassReference(JNIEnv* env, const char* class_name);

jmethodID GetMethodID(JNIEnv* env, jclass this_class, const char* name, const char* sig);

#define JNI_FUNC_START try {

#define JNI_FUNC_END(exceptionClass)                \
    }                                               \
    catch (const std::exception &e)                 \
    {                                               \
        env->ThrowNew(exceptionClass, e.what());    \
        return 0;                                   \
    }                                               \


#define JNI_FUNC_END_VOID(exceptionClass)           \
    }                                               \
    catch (const std::exception &e)                 \
    {                                               \
        env->ThrowNew(exceptionClass, e.what());    \
        return;                                     \
    }                                               \

#define JNI_FUNC_END_WITH_VECBATCH(exceptionClass, toDeleteVecBatch) \
    }                                                                \
    catch (const std::exception &e)                                  \
    {                                                                \
        VectorHelper::FreeVecBatch(toDeleteVecBatch);                \
        env->ThrowNew(exceptionClass, e.what());          \
        return 0;                                         \
    }

extern jclass runtimeExceptionClass;
extern jclass splitResultClass;
extern jclass jsonClass;
extern jclass arrayListClass;
extern jclass threadClass;

extern jmethodID jsonMethodInt;
extern jmethodID jsonMethodLong;
extern jmethodID jsonMethodHas;
extern jmethodID jsonMethodString;
extern jmethodID jsonMethodJsonObj;
extern jmethodID arrayListGet;
extern jmethodID arrayListSize;
extern jmethodID jsonMethodObj;
extern jmethodID splitResultConstructor;
extern jmethodID currentThread;
extern jmethodID threadGetId;

#endif //THESTRAL_PLUGIN_MASTER_JNI_COMMON_H
