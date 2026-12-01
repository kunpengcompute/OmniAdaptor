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

package com.huawei.boostkit.spark.jni;

import com.huawei.boostkit.spark.expression.OmniExpressionAdaptor;
import junit.framework.TestCase;
import nova.hetu.omniruntime.vector.LongVec;
import nova.hetu.omniruntime.vector.VarcharVec;
import nova.hetu.omniruntime.vector.Vec;
import org.apache.hadoop.conf.Configuration;
import org.apache.orc.Reader;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.After;
import org.junit.Before;
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

import java.io.File;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.spark.sql.types.DataTypes.LongType;
import static org.apache.spark.sql.types.DataTypes.StringType;

@FixMethodOrder(value = MethodSorters.NAME_ASCENDING )
public class OrcColumnarBatchJniReaderTest extends TestCase {
    public Configuration conf = new Configuration();
    public OrcColumnarBatchScanReader orcColumnarBatchScanReader;
    private int batchSize = 4096;

    private StructType requiredSchema;
    private int[] vecTypeIds;

    private long offset = 0;

    private long length = Integer.MAX_VALUE;

    @Before
    public void setUp() throws Exception {
        orcColumnarBatchScanReader = new OrcColumnarBatchScanReader();
        constructSchema();
        initReaderJava();
        initDataColIds();
        initRecordReaderJava();
        initBatch();
    }

    private void constructSchema() {
        requiredSchema = new StructType()
            .add("i_item_sk", LongType)
            .add("i_item_id", StringType);
    }

    private void initDataColIds() {
        // Find the required field names
        String[] requiredfieldNames = requiredSchema.fieldNames();
        // save valid cols and numbers of valid cols
        orcColumnarBatchScanReader.colsToGet = new int[requiredfieldNames.length];
        orcColumnarBatchScanReader.includedColumns = new ArrayList<>();
        // collect read cols types
        ArrayList<Integer> typeBuilder = new ArrayList<>();

        for (int i = 0; i < requiredfieldNames.length; i++) {
            String target = requiredfieldNames[i];

            // if not find, set colsToGet value -1, else set colsToGet 0
            boolean is_find = false;
            for (int j = 0; j < orcColumnarBatchScanReader.allFieldsNames.size(); j++) {
                if (target.equals(orcColumnarBatchScanReader.allFieldsNames.get(j))) {
                    orcColumnarBatchScanReader.colsToGet[i] = 0;
                    orcColumnarBatchScanReader.includedColumns.add(requiredfieldNames[i]);
                    typeBuilder.add(OmniExpressionAdaptor.sparkTypeToOmniType(requiredSchema.fields()[i].dataType()));
                    is_find = true;
                    break;
                }
            }

            if (!is_find) {
                orcColumnarBatchScanReader.colsToGet[i] = -1;
            }
        }

        vecTypeIds = typeBuilder.stream().mapToInt(Integer::intValue).toArray();
    }

    @After
    public void tearDown() throws Exception {
        System.out.println("orcColumnarBatchJniReader test finished");
    }

    private void initReaderJava() {
        File directory = new File("src/test/java/com/huawei/boostkit/spark/jni/orcsrc/000000_0");
        String path = directory.getAbsolutePath();
        URI uri = null;
        try {
            uri = new URI(path);
        } catch (URISyntaxException ignore) {
            // if URISyntaxException thrown, next line assertNotNull will interrupt the test
        }
        assertNotNull(uri);
        orcColumnarBatchScanReader.reader = orcColumnarBatchScanReader.initializeReaderJava(uri);
        assertTrue(orcColumnarBatchScanReader.reader != 0);
    }

    private void initRecordReaderJava() {
        orcColumnarBatchScanReader.recordReader = orcColumnarBatchScanReader.
            initializeRecordReaderJava(offset, length, null, requiredSchema);
        assertTrue(orcColumnarBatchScanReader.recordReader != 0);
    }

    private void initBatch() {
        orcColumnarBatchScanReader.initBatchJava(batchSize);
        assertTrue(orcColumnarBatchScanReader.batchReader != 0);
    }

    @Test
    public void testNext() {
        Vec[] vecs = new Vec[2];
        long rtn = orcColumnarBatchScanReader.next(vecs, vecTypeIds);
        assertTrue(rtn == 4096);
        assertTrue(((LongVec) vecs[0]).get(0) == 1);
        String str = new String(((VarcharVec) vecs[1]).get(0));
        assertTrue(str.equals("AAAAAAAABAAAAAAA"));
        vecs[0].close();
        vecs[1].close();
    }

    @Test
    public void testGetProgress() {
        String tmp = "";
        try {
            double progressValue = orcColumnarBatchScanReader.getProgress();
        } catch (Exception e) {
            tmp = e.getMessage();
        } finally {
            assertTrue(tmp.equals("recordReaderGetProgress is unsupported"));
        }
    }
}
