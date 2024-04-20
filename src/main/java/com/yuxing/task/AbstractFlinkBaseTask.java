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

package com.yuxing.task;

import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.lang.reflect.Constructor;

public abstract class AbstractFlinkBaseTask implements FlinkBaseTask {

    protected StreamExecutionEnvironment env;

    @Override
    public void createEnv() {
        if (env == null) {
            env = StreamExecutionEnvironment.getExecutionEnvironment();
        }
    }

    @Override
    public void initEnv() {
        env.setParallelism(3);
        env.enableCheckpointing(1000 * 10, CheckpointingMode.EXACTLY_ONCE);
    }

    public static void main(String[] args) throws Exception {
        String className = "com.yuxing.task.KafkaConsumerTask";
        Class<?> clazz = Class.forName(className);
        Constructor<?> constructor = clazz.getConstructor();
        FlinkBaseTask task = (FlinkBaseTask) constructor.newInstance();
        task.createEnv();
        task.initEnv();
        task.execute();
    }
}
