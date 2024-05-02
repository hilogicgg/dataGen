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

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.lang.reflect.Constructor;

import static com.yuxing.task.FlinkTaskOptions.CHECKPOINT_INTERVAL;
import static com.yuxing.task.FlinkTaskOptions.CLASS_NAME;
import static com.yuxing.task.FlinkTaskOptions.CONFIG_PATH;
import static com.yuxing.task.FlinkTaskOptions.DEFAULT_CHECKPOINT_INTERVAL;
import static com.yuxing.task.FlinkTaskOptions.DEFAULT_PARALLELISM;
import static com.yuxing.task.FlinkTaskOptions.JOB_NAME;
import static com.yuxing.task.FlinkTaskOptions.PARALLELISM;

public abstract class AbstractFlinkBaseTask implements FlinkBaseTask {

    protected StreamExecutionEnvironment env;

    protected final ParameterTool parameters;

    public AbstractFlinkBaseTask(ParameterTool parameters) throws Exception {
        this.parameters = parameters;
    }

    @Override
    public void createEnv() {
        if (env == null) {
            env = StreamExecutionEnvironment.getExecutionEnvironment();
        }
    }

    @Override
    public void initEnv() {
        String parallelism = parameters.get(PARALLELISM, DEFAULT_PARALLELISM);
        String checkpointInterval =
                parameters.get(CHECKPOINT_INTERVAL, DEFAULT_CHECKPOINT_INTERVAL);
        env.setParallelism(Integer.parseInt(parallelism));
        env.enableCheckpointing(
                1000 * Long.parseLong(checkpointInterval), CheckpointingMode.EXACTLY_ONCE);
    }

    public static void main(String[] args) throws Exception {
        ParameterTool commandArgs = ParameterTool.fromArgs(args);
        String className = commandArgs.get(CLASS_NAME);
        String jobName = commandArgs.get(JOB_NAME);
        String configFile = commandArgs.get(CONFIG_PATH);
        ParameterTool configFileArgs = ParameterTool.fromPropertiesFile(configFile);
        ParameterTool parameters = configFileArgs.mergeWith(commandArgs);
        Class<?> clazz = Class.forName(className);
        Constructor<?> constructor = clazz.getConstructor(ParameterTool.class);
        AbstractFlinkBaseTask task = (AbstractFlinkBaseTask) constructor.newInstance(parameters);
        task.createEnv();
        task.initEnv();
        task.execute(jobName);
    }
}
