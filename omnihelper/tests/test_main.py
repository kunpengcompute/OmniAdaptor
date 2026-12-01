# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# OmniAdaptor is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan
# PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#         http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
# KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

import unittest

from omnihelper.main import LogParser


class LogParserTestCase(unittest.TestCase):
    def test_get_column_type(self):
        table_schema = {
            "test_db.table1": [
                {
                    "column_name":"c1",
                    "data_type":"int"
                }
            ]
        }
        physical_plan = ("(6) LogicalRelation\n"
                         "Arguments: orc, [c_chain#0, user_id#1], `test_db`.`table1`, "
                         "org.apache.hadoop.hive.ql.io.orc.OrcSerde, false")
        column_type = LogParser.get_column_type(table_schema, physical_plan)
        self.assertEqual(column_type.get("c1"), "int")
