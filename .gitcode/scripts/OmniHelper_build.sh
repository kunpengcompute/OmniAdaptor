#!/bin/bash

# Copyright (c) 2026 Huawei Technologies Co., Ltd
# OmniAdaptor is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

set -ex

SCRIPT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SOURCE_ROOT=$(cd "${SCRIPT_ROOT}/../.." && pwd)
export WORKSPACE="${SOURCE_ROOT}/../"
export JAVA_HOME=/opt/buildtools/bisheng-jdk1.8.0_342
export MAVEN_HOME=/opt/buildtools/apache-maven-3.9.9
export PATH="${MAVEN_HOME}/bin:${JAVA_HOME}/bin:${JAVA_HOME}/jre/bin:$PATH"
export CLASSPATH=${JAVA_HOME}/lib:${JAVA_HOME}/jre/lib:$CLASSPATH
export MAVEN_OPTS="${MAVEN_OPTS:-} -Dmaven.repo.local=/home/jenkins/agent/build_cache/.maven_cache"
# 版本号优先取流水线入参，未传入时回落到默认值
export omnihelper_version="${omnihelper_version:-2.0.0}"
export Product_Version="${Product_Version:-26.3.RC1}"
mkdir -p ${WORKSPACE}/output

function centos7_x86_build(){
    source /etc/profile
    export LD_LIBRARY_PATH=/opt/buildtools/python3.11.4/lib:$LD_LIBRARY_PATH
    sh OmniAdaptor/omnihelper/build.sh
    cp -rf ${WORKSPACE}/OmniAdaptor/omnihelper/*.tar.gz ${WORKSPACE}/output
}
function openeuler2203_arm_build(){
    sh OmniAdaptor/omnihelper/build.sh
    cp -rf ${WORKSPACE}/OmniAdaptor/omnihelper/*.tar.gz ${WORKSPACE}/output
}

function BoostKit_omnistream_version_info(){
    touch version.txt
    echo "Product Name: Kunpeng BoostKit" >> version.txt
    echo "Product Version: ${Product_Version}" >> version.txt
    echo "Component Name: BoostKit-omnihelper" >> version.txt
    echo "Component Version: ${omnihelper_version}" >> version.txt
}

function dopackage(){
    pushd ${WORKSPACE}
    # 编译产物由 version_build_omnihelper.yml 上传到 buildcache，按分支 + 编译平台分段存放
    wget -q "https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/OmniHelper/${omnihelper_branch}/arm_compile/release/omnihelper_release_arm.tar.gz"
    wget -q "https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/OmniHelper/${omnihelper_branch}/x86_compile/release/omnihelper_release_x86.tar.gz"
    BoostKit_omnistream_version_info
    cp -rvf ${WORKSPACE}/OmniAdaptor/omnihelper/README.md ./
    zip BoostKit-omniruntime-omnihelper-${omnihelper_version}.zip *.tar.gz version.txt README.md
    #########生成json文件#########################
    python3 ${WORKSPACE}/OmniAdaptor/.gitcode/scripts/collect_software_info.py ${WORKSPACE} BoostKit-omniruntime-omnihelper-${omnihelper_version}.zip
    ###############end############################
    popd
    cp -rf ${WORKSPACE}/BoostKit-omniruntime-omnihelper-${omnihelper_version}.zip* ${WORKSPACE}/output
}

function OmniHelper_build(){
    parameter="$1"
    case ${parameter} in
        "x86_compile")
            centos7_x86_build
            ;;
        "arm_compile")
            openeuler2203_arm_build
            ;;
        "package")
            dopackage
    esac
}

OmniHelper_build $@
