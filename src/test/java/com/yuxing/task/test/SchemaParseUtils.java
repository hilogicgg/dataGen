/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.yuxing.task.test;

import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.alibaba.fastjson2.function.ObjCharConsumer;
import com.yuxing.task.util.FakeMode;
import com.yuxing.task.util.FakeRecord;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.IOUtils;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Slf4j
public class SchemaParseUtils {

    @Test
    public void testParseSchema() throws Exception {
        String resource = IOUtils.resourceToString("/schema-userdefined.json", StandardCharsets.UTF_8);
        JSONObject jsonObject = JSONObject.parseObject(resource);
        JSONObject schema = jsonObject.getJSONObject("schema");
        Map<String, String> columns = new HashMap<>();
        Map<String, String> modes = new HashMap<>();
        for (String key : schema.keySet()) {
            String type = schema.getString(key);
            columns.put(key, type);
            log.info("key = {}, value = {}", key, type);
        }
        JSONObject mode = jsonObject.getJSONObject("mode");
        columns.values().forEach(value -> modes.put(value, mode.getString(value)));
        log.info("modes = {}", modes);
        JSONObject template = jsonObject.getJSONObject("template");
        JSONObject range = jsonObject.getJSONObject("range");
        for (Map.Entry<String, String> typeMode: modes.entrySet()) {
            String type = typeMode.getKey();
            String value = typeMode.getValue();
            if (value.equals("template")) {
                JSONArray templates = template.getJSONArray(type);
                log.info("template = {}", templates);
            }
            if (value.equals("range")) {
                JSONObject rangeConfiguration = range.getJSONObject(type);
                Integer min = rangeConfiguration.getInteger("min");
                Integer max = rangeConfiguration.getInteger("max");
                log.info("type = {}, min = {} and max = {}", type, min, max);
            }
        }
        for (Map.Entry<String, String> kv : columns.entrySet()) {
            String name = kv.getKey();
            String type = kv.getValue();
            FakeMode fakeMode = FakeMode.of(modes.get(type));
            List<Object> templates = new ArrayList<>();
            FakeRecord.RangeInformation<Integer> rangeInformation = null;
            if (fakeMode == FakeMode.TEMPLATE) {
                JSONArray jsonArray = template.getJSONArray(type);
                List<Object> list = jsonArray.toList(Object.class);
                templates.addAll(list);
            }
            if (fakeMode == FakeMode.RANGE) {
                JSONObject rangeInfo = range.getJSONObject(type);
                Integer min = rangeInfo.getInteger("min");
                Integer max = rangeInfo.getInteger("max");
                rangeInformation = FakeRecord.RangeInformation.<Integer>builder()
                        .min(min)
                        .max(max)
                        .build();
            }
            FakeRecord.FakeColumn<Object, Integer> column = FakeRecord.FakeColumn.<Object, Integer>builder()
                    .name(name)
                    .type(type)
                    .mode(fakeMode)
                    .template(templates)
                    .rangeInformation(rangeInformation)
                    .build();
            log.info("column = {}", column);
        }
    }
}
