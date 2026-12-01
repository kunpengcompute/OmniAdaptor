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

package org.apache.spark.sql.execution.vectorized;

import junit.framework.TestCase;
import org.apache.spark.sql.types.DataTypes;
import org.junit.After;
import org.junit.Before;
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

import static org.junit.Assert.*;

/**
 *  OmniColumnVector Test
 *
 *  @since 2025-09-15
 */
@FixMethodOrder(value = MethodSorters.NAME_ASCENDING)
public class OmniColumnVectorTest extends TestCase {
    @Before
    public void setUp() throws Exception {
    }

    @After
    public void tearDown() throws Exception {
        System.out.println("OmniColumnVectorTest test finished");
    }


    @Test
    public void testNewOmniColumnVector() {
        OmniColumnVector vecTmp = new OmniColumnVector(4096, DataTypes.LongType, true);
        LongVec vecLong = new LongVec(4096);
        vecTmp.setVec(vecLong);
        vecTmp.putLong(0, 123L);
        assertTrue(vecTmp.getLong(0) == 123L);
        assertTrue(vecTmp.getVec() != null);
        vecTmp.close();

        OmniColumnVector vecTmp1 = new OmniColumnVector(4096, DataTypes.IntegerType, true);
        IntVec vecInt = new IntVec(4096);
        vecTmp1.setVec(vecInt);
        vecTmp1.putInt(0, 123);
        assertTrue(vecTmp1.getInt(0) == 123);
        assertTrue(vecTmp1.getVec() != null);
        vecTmp1.close();

        OmniColumnVector vecTmp3 = new OmniColumnVector(4096, DataTypes.BooleanType, true);
        BooleanVec vecBoolean = new BooleanVec(4096);
        vecTmp3.setVec(vecBoolean);
        vecTmp3.putBoolean(0, true);
        assertTrue(vecTmp3.getBoolean(0) == true);
        assertTrue(vecTmp3.getVec() != null);
        vecTmp3.close();

        OmniColumnVector vecTmp4 = new OmniColumnVector(4096, DataTypes.BooleanType, false);
        BooleanVec vecBoolean1 = new BooleanVec(4096);
        vecTmp4.setVec(vecBoolean1);
        vecTmp4.putBoolean(0, true);
        assertTrue(vecTmp4.getBoolean(0) == true);
        assertTrue(vecTmp4.getVec() != null);
        vecTmp4.close();
    }

    @Test
    public void testGetsPuts() {
        OmniColumnVector vecTmp = new OmniColumnVector(4096, DataTypes.LongType, true);
        LongVec vecLong = new LongVec(4096);
        vecTmp.setVec(vecLong);
        vecTmp.putLongs(0, 10, 123L);
        long[] gets = vecTmp.getLongs(0, 10);
        for (long i : gets) {
            assertTrue(i == 123L);
        }
        assertTrue(vecTmp.getVec() != null);
        vecTmp.close();

        OmniColumnVector vecTmp1 = new OmniColumnVector(4096, DataTypes.IntegerType, true);
        IntVec vecInt = new IntVec(4096);
        vecTmp1.setVec(vecInt);
        vecTmp1.putInts(0, 10, 123);
        int[] getInts = vecTmp1.getInts(0, 10);
        for (int i : getInts) {
            assertTrue(i == 123);
        }
        assertTrue(vecTmp1.getVec() != null);
        vecTmp1.close();

        OmniColumnVector vecTmp3 = new OmniColumnVector(4096, DataTypes.BooleanType, true);
        BooleanVec vecBoolean = new BooleanVec(4096);
        vecTmp3.setVec(vecBoolean);
        vecTmp3.putBooleans(0, 10, true);
        boolean[] getBools = vecTmp3.getBooleans(0, 10);
        for (boolean i : getBools) {
            assertTrue(i == true);
        }
        assertTrue(vecTmp3.getVec() != null);
        vecTmp3.close();

        OmniColumnVector vecTmp4 = new OmniColumnVector(4096, DataTypes.BooleanType, false);
        BooleanVec vecBoolean1 = new BooleanVec(4096);
        vecTmp4.setVec(vecBoolean1);
        vecTmp4.putBooleans(0, 10, true);
        boolean[] getBools1 = vecTmp4.getBooleans(0, 10);
        for (boolean i : getBools1) {
            assertTrue(i == true);
        }
        System.out.println(vecTmp4.getBoolean(0));
        assertTrue(vecTmp4.getBoolean(0) == true);
        assertTrue(vecTmp4.getVec() != null);
        vecTmp4.close();
    }

}
