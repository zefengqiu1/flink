package com.worker1.worker1.flink.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.util.*;
import java.util.stream.Collectors;
import java.util.Properties;

// ---------------------------
// 主程序
// ---------------------------
public class DanmakuFlinkJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // 本地测试

        // ---------------------------
        // Kafka Source
        // ---------------------------
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "kafka:9093");
        props.setProperty("group.id", "flink-danmaku-group");

        DataStream<Danmaku> stream = env
                .fromSource(
                        org.apache.flink.connector.kafka.source.KafkaSource.<String>builder()
                                .setBootstrapServers("kafka:9093")
                                .setTopics("danmaku")
                                .setGroupId("flink-danmaku-group")
                                .setValueOnlyDeserializer(new SimpleStringSchema())  // <-- 反序列化器
                                .build(),
                        WatermarkStrategy.<String>forMonotonousTimestamps()
                                .withTimestampAssigner((json, ts) -> {
                                    try {
                                        ObjectMapper mapper = new ObjectMapper();
                                        Danmaku d = mapper.readValue(json, Danmaku.class);
                                        return d.getTimestamp();
                                    } catch (Exception e) {
                                        return ts;
                                    }
                                }),
                        "KafkaSource"
                )
                .map(json -> {
                    ObjectMapper mapper = new ObjectMapper();
                    return mapper.readValue(json, Danmaku.class);
                });

        // ---------------------------
        // 窗口聚合
        // ---------------------------
        DataStream<DanmakuAggregation> aggStream = stream
                .keyBy(Danmaku::getRoomId)
                .window(TumblingEventTimeWindows.of(Time.seconds(60))) // 10秒滚动窗口
                .process(new FullWindowFunction());

        // ---------------------------
        // ClickHouse Sink
        // ---------------------------
        aggStream.addSink(ClickHouseJdbcSink.createSink()).name("write to click house");

        // ---------------------------
        // Redis Sink
        // ---------------------------
        aggStream.addSink(RedisSink.createSink()).name("write to redis");

        env.execute("DanmakuFlinkJob");
    }

    // ---------------------------
    // 窗口聚合函数
    // ---------------------------
    public static class FullWindowFunction extends ProcessWindowFunction<Danmaku, DanmakuAggregation, String, TimeWindow> {
        @Override
        public void process(String roomId, Context context, Iterable<Danmaku> elements, Collector<DanmakuAggregation> out) {
            long pv = 0;
            Set<String> userSet = new HashSet<>();
            Map<String, Integer> wordCount = new HashMap<>();
            Map<String, Long> userCount = new HashMap<>();

            for (Danmaku danmaku : elements) {
                pv++;
                String userId = danmaku.getUserId();
                userSet.add(userId);
                userCount.put(userId, userCount.getOrDefault(userId, 0L) + 1);

                String content = danmaku.getContent();
                String[] words = content.toLowerCase().split("[\\s,;!?。，！？]+");
                for (String word : words) {
                    if (word.length() >= 2) {
                        wordCount.put(word, wordCount.getOrDefault(word, 0) + 1);
                    }
                }
            }

            List<String> topHotWords = wordCount.entrySet().stream()
                    .sorted((a, b) -> b.getValue().compareTo(a.getValue()))
                    .limit(10)
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());

            List<UserCount> topUsers = userCount.entrySet().stream()
                    .sorted((a, b) -> b.getValue().compareTo(a.getValue()))
                    .limit(10)
                    .map(e -> new UserCount(e.getKey(), e.getValue()))
                    .collect(Collectors.toList());

            long windowStart = context.window().getStart();
            long windowEnd = context.window().getEnd();

            DanmakuAggregation agg = new DanmakuAggregation(
                    roomId, windowStart, windowEnd, pv, (long) userSet.size(),
                    topHotWords, topUsers
            );
            out.collect(agg);
        }
    }

    // ---------------------------
    // ClickHouse Sink
    // ---------------------------
    public static class ClickHouseJdbcSink {
        public static org.apache.flink.streaming.api.functions.sink.SinkFunction<DanmakuAggregation> createSink() {
            return JdbcSink.sink(
                    "INSERT INTO danmaku_agg " +
                            "(room_id, window_start, window_end, pv, uv, top_hotwords, top_users) " +
                            "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (PreparedStatement ps, DanmakuAggregation value) -> {
                        ps.setString(1, value.getRoomId());
                        ps.setTimestamp(2, new Timestamp(value.getWindowStart()));
                        ps.setTimestamp(3, new Timestamp(value.getWindowEnd()));
                        ps.setLong(4, value.getPv());
                        ps.setLong(5, value.getUv());

                        String hotwords = String.join(",", value.getTopHotWords());
                        ps.setString(6, hotwords);

                        String topUsers = value.getTopUsers().stream()
                                .map(uc -> uc.getUserId() + ":" + uc.getCount())
                                .collect(Collectors.joining(","));
                        ps.setString(7, topUsers);
                    },
                    JdbcExecutionOptions.builder()
                            .withBatchSize(1)
                            .withBatchIntervalMs(2000)
                            .withMaxRetries(3)
                            .build(),
                    new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                            .withUrl("jdbc:clickhouse://clickhouse:8123/danmu?compress=false")
                            .withDriverName("com.clickhouse.jdbc.ClickHouseDriver")
                            .withUsername("default")
                            .withPassword("mypassword")
                            .build()
            );
        }
    }

    // ---------------------------
    // Redis Sink
    // ---------------------------
    public static class RedisSink {
        public static org.apache.flink.streaming.api.functions.sink.SinkFunction<DanmakuAggregation> createSink() {
            return new RichSinkFunction<DanmakuAggregation>() {
                private transient JedisPool jedisPool;

                @Override
                public void open(Configuration parameters) {
                    jedisPool = new JedisPool("redis", 6379);
                }

                @Override
                public void invoke(DanmakuAggregation value, Context context) {
                    try (Jedis jedis = jedisPool.getResource()) {
                        String roomId = value.getRoomId();
                        jedis.set("room:" + roomId + ":hotwords", String.join(",", value.getTopHotWords()));
                        jedis.expire("room:" + roomId + ":hotwords", 120);

                        String topUsers = value.getTopUsers().stream()
                                .map(uc -> uc.getUserId() + ":" + uc.getCount())
                                .collect(Collectors.joining(","));
                        jedis.set("room:" + roomId + ":userRank", topUsers);
                        jedis.expire("room:" + roomId + ":userRank", 120);
                    }
                }

                @Override
                public void close() {
                    if (jedisPool != null) jedisPool.close();
                }
            };
        }
    }

    // ---------------------------
    // 数据模型
    // ---------------------------
    public static class Danmaku {
        private String roomId;
        private String userId;
        private String content;
        private long timestamp;

        // getters & setters
        public String getRoomId() { return roomId; }
        public void setRoomId(String roomId) { this.roomId = roomId; }
        public String getUserId() { return userId; }
        public void setUserId(String userId) { this.userId = userId; }
        public String getContent() { return content; }
        public void setContent(String content) { this.content = content; }
        public long getTimestamp() { return timestamp; }
        public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
    }

    public static class UserCount {
        private String userId;
        private long count;
        public UserCount(String userId, long count) { this.userId = userId; this.count = count; }
        public String getUserId() { return userId; }
        public long getCount() { return count; }
    }

    public static class DanmakuAggregation {
        private String roomId;
        private long windowStart;
        private long windowEnd;
        private long pv;
        private long uv;
        private List<String> topHotWords;
        private List<UserCount> topUsers;

        public DanmakuAggregation(String roomId, long windowStart, long windowEnd,
                                  long pv, long uv, List<String> topHotWords, List<UserCount> topUsers) {
            this.roomId = roomId;
            this.windowStart = windowStart;
            this.windowEnd = windowEnd;
            this.pv = pv;
            this.uv = uv;
            this.topHotWords = topHotWords;
            this.topUsers = topUsers;
        }

        public String getRoomId() { return roomId; }
        public long getWindowStart() { return windowStart; }
        public long getWindowEnd() { return windowEnd; }
        public long getPv() { return pv; }
        public long getUv() { return uv; }
        public List<String> getTopHotWords() { return topHotWords; }
        public List<UserCount> getTopUsers() { return topUsers; }
    }
}
