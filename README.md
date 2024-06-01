# Flink job common framework

This is the common framework for Flink jobs, developers can use it to develop flink jobs quickly.

There are some common parameters:

- class-name: The name of the job class
- config-path: The path to the config file for the flink job
- parallelism: The number of parallelism for the flink job
- checkpoint-interval: The checkpoint interval for the flink job
- job-name: The name of the flink job


## KafkaConsumerTask
> com.yuxing.task.KafkaConsumerTask

### parameters

- kafka.bootstrap.servers
- kafka.consumer.group
- kafka.commit.on.checkpoint
- kafka.topics

