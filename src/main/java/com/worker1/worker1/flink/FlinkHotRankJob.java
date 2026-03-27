package com.worker1.worker1.flink;
// https://www.uber.com/blog/real-time-exactly-once-ad-event-processing/
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import redis.clients.jedis.Jedis;
import org.apache.flink.api.common.typeinfo.Types;

import java.time.Duration;
// 这个不用了！！！！！！
public class FlinkHotRankJob {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9093")
                .setTopics("image-view-events")
                .setGroupId("flink-hot-rank-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> stream = env.fromSource(
                source,
                WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5)),
                "Kafka Source"
        );


        DataStream<Tuple2<String, Long>> result = stream
                .map(json -> {
                    String imageId = json.split("\"imageId\":\"")[1].split("\"")[0];
                    return new Tuple2<>(imageId, 1L);
                })
                .returns(Types.TUPLE(Types.STRING, Types.LONG))
                .keyBy(t -> t.f0)
                .window(TumblingProcessingTimeWindows.of(Time.minutes(5)))
                .aggregate(new CountAgg());


        result.addSink(new RedisZSetSink("redis", 6379));

        env.execute("Image Hot Rank Job");
    }

    public static class CountAgg
            implements AggregateFunction<Tuple2<String, Long>, Long, Tuple2<String, Long>> {

        private String key;

        @Override
        public Long createAccumulator() {
            return 0L;
        }

        @Override
        public Long add(Tuple2<String, Long> value, Long acc) {
            key = value.f0;
            return acc + value.f1;
        }

        @Override
        public Tuple2<String, Long> getResult(Long acc) {
            return new Tuple2<>(key, acc);
        }

        @Override
        public Long merge(Long a, Long b) {
            return a + b;
        }
    }

    public static class RedisZSetSink
            extends RichSinkFunction<Tuple2<String, Long>> {

        private final String host;
        private final int port;
        private transient Jedis jedis;

        public RedisZSetSink(String host, int port) {
            this.host = host;
            this.port = port;
        }

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            jedis = new Jedis(host, port);
        }

        @Override
        public void invoke(Tuple2<String, Long> value, Context context) {
            jedis.zincrby("rank:realtime", value.f1, value.f0);
        }

        @Override
        public void close() {
            if (jedis != null) {
                jedis.close();
            }
        }
    }
}
