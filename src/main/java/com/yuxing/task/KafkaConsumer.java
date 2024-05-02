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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

public class KafkaConsumer {
    public static void main(String[] args) throws Exception {

        // 1. 创建执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. 为执行环境增加相对应的配置
        env.setParallelism(3);

        env.enableCheckpointing(1000 * 30, CheckpointingMode.EXACTLY_ONCE);

        // 3. 业务处理流程

        // 3.1 创建一个kafka source
        SimpleStringSchema deserializationSchema = new SimpleStringSchema();
        KafkaSource<String> kafkaSource =
                KafkaSource.<String>builder()
                        // 指定kafka的地址
                        .setBootstrapServers("hadoop001:9092,hadoop002:9092,hadoop003:9093")
                        // 指定deserialization schema
                        .setDeserializer(
                                KafkaRecordDeserializationSchema.valueOnly(deserializationSchema))
                        // 指定消费的group id
                        .setGroupId("yuxing")
                        // 指定消费offset的策略
                        .setStartingOffsets(
                                OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                        // 指定offset自动commit
                        .setProperty("commit.offsets.on.checkpoint", "true")
                        // 设置监听的topic
                        .setTopics("yuxing")
                        .build();

        DataStreamSource<String> kafkaDataStreamSource =
                env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka-source");

        kafkaDataStreamSource.print();

        // 4. 启动作业
        env.execute();
    }
}
