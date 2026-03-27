package com.worker1.worker1.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.worker1.worker1.flink.model.*;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.time.Duration;
import java.time.LocalDate;

/**
 * Flink 实时数据处理作业
 */
public class RealtimeAnalyticsJob {

    private static final ObjectMapper objectMapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(60000); // 1分钟 checkpoint

        processImageViewEvents(env);
//        processSearchEvents(env);
        processPageViewEvents(env);

        env.execute("Realtime Analytics Job");
    }

    // ==================== 处理图片浏览事件 ====================
    private static void processImageViewEvents(StreamExecutionEnvironment env) throws Exception {
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9093")
                .setTopics("image-view-events")
                .setGroupId("flink-image-view-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(10)),
                "Kafka Image View Source"
        );

        DataStream<ImageViewEvent> eventStream = kafkaStream
                .map(RealtimeAnalyticsJob::parseImageViewEvent)
                .filter(event -> event != null)
                .map(event -> {
                    event.setViewDuration(normalizeViewDurationSeconds(event.getViewDuration()));
                    return event;
                })
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<ImageViewEvent>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                                .withTimestampAssigner((event, timestamp) -> event.getEventTimestamp())
                );

        // 写入 ODS
        eventStream.addSink(JdbcSink.sink(
                "INSERT INTO dw_ods.ods_image_view_log " +
                        "(event_id, user_id, session_id, device_type, browser, os, " +
                        "image_id, image_title, country, labels, view_duration, scroll_depth, " +
                        "event_timestamp, etl_date) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (statement, event) -> {
                    statement.setString(1, event.getEventId());
                    statement.setString(2, event.getUserId());
                    statement.setString(3, event.getSessionId());
                    statement.setString(4, event.getDeviceType());
                    statement.setString(5, event.getBrowser());
                    statement.setString(6, event.getOs());
                    statement.setString(7, event.getImageId());
                    statement.setString(8, event.getImageTitle());
                    statement.setString(9, event.getCountry());
                    statement.setString(10, String.join(",", event.getLabels()));
                    statement.setInt(11, event.getViewDuration());
                    statement.setFloat(12, event.getScrollDepth());
                    statement.setTimestamp(13, new java.sql.Timestamp(event.getEventTimestamp()));
                    statement.setDate(14, java.sql.Date.valueOf(LocalDate.now()));
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(100)
                        .withBatchIntervalMs(1000)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:clickhouse://clickhouse:8123/dw_dws?user=default&password=mypassword&compress=false")
                        .withDriverName("com.clickhouse.jdbc.ClickHouseDriver")
                        .withUsername("default")
                        .withPassword("mypassword")
                        .build()
        )).name("Write to ODS Image View Log");

        // 5分钟窗口聚合
        DataStream<ImageViewStats> realtimeStats = eventStream
                .keyBy(ImageViewEvent::getImageId)
                .window(TumblingEventTimeWindows.of(Time.minutes(5)))
                .aggregate(new ImageViewAggregator())
                .name("5min Window Aggregation");

        realtimeStats.addSink(JdbcSink.sink(
                "INSERT INTO dw_dws.dws_image_realtime_stats " +
                        "(window_start, window_end, image_id, pv, uv, avg_duration) " +
                        "VALUES (?, ?, ?, ?, ?, ?)",
                (statement, stats) -> {
                    statement.setTimestamp(1, new java.sql.Timestamp(stats.getWindowStart()));
                    statement.setTimestamp(2, new java.sql.Timestamp(stats.getWindowEnd()));
                    statement.setString(3, stats.getImageId());
                    statement.setLong(4, stats.getPv());
                    statement.setLong(5, stats.getUv());
                    statement.setDouble(6, stats.getAvgDuration());
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(50)
                        .withBatchIntervalMs(2000)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:clickhouse://clickhouse:8123/dw_dws?user=default&password=mypassword&compress=false")
                        .withDriverName("com.clickhouse.jdbc.ClickHouseDriver")
                        .withUsername("default")
                        .withPassword("mypassword")
                        .build()
        )).name("Write Realtime Stats");
    }

    // ==================== 处理搜索事件 ====================
    private static void processSearchEvents(StreamExecutionEnvironment env) {
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9093")
                .setTopics("search-events")
                .setGroupId("flink-search-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(10)),
                "Kafka Search Source"
        );

        kafkaStream
                .map(RealtimeAnalyticsJob::parseSearchEvent)
                .filter(event -> event != null)
                .addSink(JdbcSink.sink(
                        "INSERT INTO dw_ods.ods_search_log " +
                                "(event_id, user_id, session_id, device_type, keyword, result_count, " +
                                "clicked_results, click_positions, sort_type, filter_country, event_timestamp, etl_date) " +
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (statement, event) -> {
                            statement.setString(1, event.getEventId());
                            statement.setString(2, event.getUserId());
                            statement.setString(3, event.getSessionId());
                            statement.setString(4, event.getDeviceType());
                            statement.setString(5, event.getKeyword());
                            statement.setInt(6, event.getResultCount());
                            statement.setString(7, String.join(",", event.getClickedResults()));
                            statement.setString(8, event.getClickPositions().toString());
                            statement.setString(9, event.getSortType());
                            statement.setString(10, event.getFilterCountry());
                            statement.setTimestamp(11, new java.sql.Timestamp(event.getEventTimestamp()));
                            statement.setDate(12, java.sql.Date.valueOf(LocalDate.now()));
                        },
                        JdbcExecutionOptions.builder()
                                .withBatchSize(100)
                                .withBatchIntervalMs(1000)
                                .build(),
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl("jdbc:clickhouse://clickhouse:8123/dw_ods?user=default&password=mypassword&compress=false")
                                .withDriverName("com.clickhouse.jdbc.ClickHouseDriver")
                                .withUsername("default")
                                .withPassword("mypassword")
                                .build()
                ));
    }

    // ==================== 处理页面浏览事件 ====================
    private static void processPageViewEvents(StreamExecutionEnvironment env) {
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9093")
                .setTopics("page-view-events")
                .setGroupId("flink-pageview-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(10)),
                "Kafka Page View Source"
        );

        kafkaStream
                .map(RealtimeAnalyticsJob::parsePageViewEvent)
                .filter(event -> event != null)
                .addSink(JdbcSink.sink(
                        "INSERT INTO dw_ods.ods_page_view_log " +
                                "(event_id, user_id, session_id, device_type, browser, os, screen_resolution, " +
                                "page_type, page_url, referrer, event_timestamp, etl_date) " +
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (statement, event) -> {
                            statement.setString(1, event.getEventId());
                            statement.setString(2, event.getUserId());
                            statement.setString(3, event.getSessionId());
                            statement.setString(4, event.getDeviceType());
                            statement.setString(5, event.getBrowser());
                            statement.setString(6, event.getOs());
                            statement.setString(7, event.getScreenResolution());
                            statement.setString(8, event.getPageType());
                            statement.setString(9, event.getPageUrl());
                            statement.setString(10, event.getReferrer());
                            statement.setTimestamp(11, new java.sql.Timestamp(event.getEventTimestamp()));
                            statement.setDate(12, java.sql.Date.valueOf(LocalDate.now()));
                        },
                        JdbcExecutionOptions.builder()
                                .withBatchSize(100)
                                .withBatchIntervalMs(1000)
                                .build(),
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl("jdbc:clickhouse://clickhouse:8123/dw_ods?user=default&password=mypassword&compress=false")
                                .withDriverName("com.clickhouse.jdbc.ClickHouseDriver")
                                .withUsername("default")
                                .withPassword("mypassword")
                                .build()
                ));
    }

    // ==================== 解析方法 ====================
    private static ImageViewEvent parseImageViewEvent(String json) {
        try {
            JsonNode root = objectMapper.readTree(json);
            JsonNode userInfo = root.get("userInfo");
            JsonNode event = root.get("event");

            ImageViewEvent viewEvent = new ImageViewEvent();
            viewEvent.setEventId(java.util.UUID.randomUUID().toString());
            viewEvent.setUserId(userInfo.get("userId").asText());
            viewEvent.setSessionId(userInfo.get("sessionId").asText());
            viewEvent.setDeviceType(userInfo.get("deviceType").asText());
            viewEvent.setBrowser(userInfo.get("browser").asText());
            viewEvent.setOs(userInfo.get("os").asText());

            viewEvent.setImageId(event.get("imageId").asText());
            viewEvent.setImageTitle(event.get("imageTitle").asText());
            viewEvent.setCountry(event.get("country").asText());

            java.util.List<String> labels = new java.util.ArrayList<>();
            if (event.has("labels")) {
                event.get("labels").forEach(label -> labels.add(label.asText()));
            }
            viewEvent.setLabels(labels);

            viewEvent.setViewDuration(
                    event.has("viewDuration")
                            ? normalizeViewDurationSeconds(event.get("viewDuration").asLong())
                            : 0
            );
            viewEvent.setScrollDepth(event.has("scrollDepth") ? (float) event.get("scrollDepth").asDouble() : 0.0f);
            viewEvent.setEventTimestamp(event.get("timestamp").asLong());

            return viewEvent;
        } catch (Exception e) {
            System.err.println("Failed to parse image view event: " + e.getMessage());
            return null;
        }
    }

    private static SearchEvent parseSearchEvent(String json) {
        try {
            JsonNode root = objectMapper.readTree(json);
            JsonNode userInfo = root.get("userInfo");
            JsonNode event = root.get("event");

            SearchEvent searchEvent = new SearchEvent();
            searchEvent.setEventId(java.util.UUID.randomUUID().toString());
            searchEvent.setUserId(userInfo.get("userId").asText());
            searchEvent.setSessionId(userInfo.get("sessionId").asText());
            searchEvent.setDeviceType(userInfo.get("deviceType").asText());

            searchEvent.setKeyword(event.get("keyword").asText());
            searchEvent.setResultCount(event.get("resultCount").asInt());
            searchEvent.setSortType(event.has("sortType") ? event.get("sortType").asText() : "default");

            java.util.List<String> clickedResults = new java.util.ArrayList<>();
            if (event.has("clickedResults")) {
                event.get("clickedResults").forEach(r -> clickedResults.add(r.asText()));
            }
            searchEvent.setClickedResults(clickedResults);

            java.util.List<Integer> clickPositions = new java.util.ArrayList<>();
            if (event.has("clickPositions")) {
                event.get("clickPositions").forEach(p -> clickPositions.add(p.asInt()));
            }
            searchEvent.setClickPositions(clickPositions);

            searchEvent.setFilterCountry(
                    event.has("filters") && event.get("filters").has("country")
                            ? event.get("filters").get("country").asText()
                            : ""
            );

            searchEvent.setEventTimestamp(event.get("timestamp").asLong());

            return searchEvent;
        } catch (Exception e) {
            System.err.println("Failed to parse search event: " + e.getMessage());
            return null;
        }
    }

    private static PageViewEvent parsePageViewEvent(String json) {
        try {
            JsonNode root = objectMapper.readTree(json);
            JsonNode userInfo = root.get("userInfo");
            JsonNode event = root.get("event");

            PageViewEvent pageViewEvent = new PageViewEvent();
            pageViewEvent.setEventId(java.util.UUID.randomUUID().toString());
            pageViewEvent.setUserId(userInfo.get("userId").asText());
            pageViewEvent.setSessionId(userInfo.get("sessionId").asText());
            pageViewEvent.setDeviceType(userInfo.get("deviceType").asText());
            pageViewEvent.setBrowser(userInfo.get("browser").asText());
            pageViewEvent.setOs(userInfo.get("os").asText());
            pageViewEvent.setScreenResolution(userInfo.get("screenResolution").asText());

            pageViewEvent.setPageType(event.get("pageType").asText());
            pageViewEvent.setPageUrl(event.get("pageUrl").asText());
            pageViewEvent.setReferrer(event.has("referrer") ? event.get("referrer").asText() : "");
            pageViewEvent.setEventTimestamp(event.get("timestamp").asLong());

            return pageViewEvent;
        } catch (Exception e) {
            System.err.println("Failed to parse page view event: " + e.getMessage());
            return null;
        }
    }

    private static int normalizeViewDurationSeconds(long rawDuration) {
        if (rawDuration <= 0) {
            return 0;
        }
        return rawDuration >= 1000
                ? (int) Math.round(rawDuration / 1000.0)
                : (int) rawDuration;
    }

    // ==================== Aggregator ====================
    static class ImageViewAggregator implements AggregateFunction<ImageViewEvent, ImageViewAccumulator, ImageViewStats> {
        @Override
        public ImageViewAccumulator createAccumulator() {
            return new ImageViewAccumulator();
        }

        @Override
        public ImageViewAccumulator add(ImageViewEvent event, ImageViewAccumulator acc) {
            acc.imageId = event.getImageId();
            acc.pv++;
            acc.userIds.add(event.getUserId());
            acc.totalDuration += event.getViewDuration();
            if (acc.windowStart == 0) {
                acc.windowStart = event.getEventTimestamp();
            }
            acc.windowEnd = event.getEventTimestamp();
            return acc;
        }

        @Override
        public ImageViewStats getResult(ImageViewAccumulator acc) {
            ImageViewStats stats = new ImageViewStats();
            stats.setImageId(acc.imageId);
            stats.setPv(acc.pv);
            stats.setUv(acc.userIds.size());
            stats.setAvgDuration(acc.pv > 0 ? (double) acc.totalDuration / acc.pv : 0);
            stats.setWindowStart(acc.windowStart);
            stats.setWindowEnd(acc.windowEnd);
            return stats;
        }

        @Override
        public ImageViewAccumulator merge(ImageViewAccumulator a, ImageViewAccumulator b) {
            a.pv += b.pv;
            a.userIds.addAll(b.userIds);
            a.totalDuration += b.totalDuration;
            a.windowStart = Math.min(a.windowStart, b.windowStart);
            a.windowEnd = Math.max(a.windowEnd, b.windowEnd);
            return a;
        }
    }

    // ==================== POJO 类 ====================






}
