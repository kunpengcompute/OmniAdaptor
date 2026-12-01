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

import junit.framework.TestCase;
import nova.hetu.omniruntime.vector.Vec;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.schema.Type;
import org.apache.spark.sql.catalyst.util.RebaseDateTime;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.After;
import org.junit.Before;
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;
import scala.Option;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.spark.sql.types.DataTypes.*;

@FixMethodOrder(value = MethodSorters.NAME_ASCENDING)
public class ParquetColumnarBatchJniReaderTest extends TestCase {
    private ParquetColumnarBatchScanReader parquetColumnarBatchScanReader;

    private Vec[] vecs;

    private boolean[] missingColumns;
    private StructType schema;
    private List<DataType> types;

    @Before
    public void setUp() throws Exception {
        constructSchema();
        parquetColumnarBatchScanReader = new ParquetColumnarBatchScanReader(schema,
                new RebaseDateTime.RebaseSpec(null, Option.empty()), new RebaseDateTime.RebaseSpec(null, Option.empty()),
                Arrays.stream(schema.fields()).map(field -> (Type) null).collect(Collectors.toList()));

        File file = new File("src/test/java/com/huawei/boostkit/spark/jni/parquetsrc/parquet_data_all_type");
        String path = file.getAbsolutePath();
        parquetColumnarBatchScanReader.initializeReaderJava(new Path(path), 4096);
        parquetColumnarBatchScanReader.initializeRecordReaderJava(0, 100000, schema.fieldNames(), null);
        missingColumns = new boolean[schema.fieldNames().length];
        Arrays.fill(missingColumns, false);
        vecs = new Vec[schema.fieldNames().length];
    }

    private void constructSchema() {
        schema = new StructType()
            .add("c1", IntegerType)
            .add("c2", StringType)
            .add("c4", LongType)
            .add("c7", DoubleType)
            .add("c8", createDecimalType(9, 8))
            .add("c9", createDecimalType(18, 5))
            .add("c10", BooleanType)
            .add("c11", ShortType)
            .add("c13", DateType);

        types = new ArrayList<>();
        for (StructField f: schema.fields()) {
            types.add(f.dataType());
        }
    }


    @After
    public void tearDown() throws Exception {
        parquetColumnarBatchScanReader.close();
        for (Vec vec : vecs) {
            vec.close();
        }
    }

    @Test
    public void testRead() {
        long num = parquetColumnarBatchScanReader.next(vecs, missingColumns, types);
        assertTrue(num == 1);
    }
}
