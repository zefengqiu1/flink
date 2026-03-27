package com.worker1.worker1.flink.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.worker1.worker1.flink.model.Danmaku;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class DanmakuSimulator {
    // Kafka 配置
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC = "danmaku";

    // 模拟参数
    private static final int TOTAL_ROOMS = 5;              // 模拟的房间数
    private static final int TOTAL_USERS_PER_ROOM = 100;   // 每个房间的用户数
    private static final int MESSAGES_PER_SECOND = 50;     // 每秒发送的弹幕总数

    // 弹幕内容词库
    private static final List<String> NOUNS = Arrays.asList(
            "主播", "直播", "礼物", "点赞", "关注", "弹幕", "互动", "内容", "表演", "唱歌"
    );
    private static final List<String> VERBS = Arrays.asList(
            "真棒", "好看", "喜欢", "加油", "支持", "精彩", "厉害", "有趣", "感动", "搞笑"
    );
    private static final List<String> ADJECTIVES = Arrays.asList(
            "非常", "特别", "超级", "十分", "好", "很", "太", "真", "绝了", "无敌"
    );

    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final List<String> roomIds = new ArrayList<>();
    private final Map<String, List<String>> roomUsers = new HashMap<>();
    private final Random random = new Random();
    private final AtomicLong messageCount = new AtomicLong(0);

    public DanmakuSimulator() {
        // 初始化 Kafka 生产者
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        this.producer = new KafkaProducer<>(props);

        // 初始化房间和用户
        for (int i = 1; i <= TOTAL_ROOMS; i++) {
            String roomId = "room_" + (100000L + i);   // 例如 "room_100001"
            roomIds.add(roomId);
            List<String> users = new ArrayList<>();
            for (int j = 1; j <= TOTAL_USERS_PER_ROOM; j++) {
                users.add("user_" + roomId + "_" + j);
            }
            roomUsers.put(roomId, users);
        }
    }

    /**
     * 生成随机弹幕内容
     */
    private String generateContent() {
        // 随机组合：形容词 + 名词 + 动词，或者简单句式
        int pattern = random.nextInt(3);
        switch (pattern) {
            case 0:
                return ADJECTIVES.get(random.nextInt(ADJECTIVES.size())) +
                        NOUNS.get(random.nextInt(NOUNS.size())) +
                        VERBS.get(random.nextInt(VERBS.size()));
            case 1:
                return NOUNS.get(random.nextInt(NOUNS.size())) +
                        VERBS.get(random.nextInt(VERBS.size()));
            default:
                return VERBS.get(random.nextInt(VERBS.size())) + "！";
        }
    }

    /**
     * 生成一条弹幕并发送
     */
    private void sendOneDanmaku() {
        try {
            // 随机选择房间（此时 roomIds 是 List<String>）
            String roomId = roomIds.get(random.nextInt(roomIds.size()));
            // 直接使用 String 键获取用户列表
            List<String> users = roomUsers.get(roomId);   // 不再为 null
            if (users == null || users.isEmpty()) {
                System.err.println("房间 " + roomId + " 没有用户数据");
                return;
            }
            String userId = users.get(random.nextInt(users.size()));

            Danmaku danmaku = new Danmaku();
            danmaku.setRoomId(roomId);
            danmaku.setUserId(userId);
            danmaku.setContent(generateContent());
            danmaku.setTimestamp(System.currentTimeMillis());

            String json = objectMapper.writeValueAsString(danmaku);
            // 使用 roomId 作为 key，保证同房间消息顺序（可选）
            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, String.valueOf(roomId), json);
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    System.err.println("发送失败: " + exception.getMessage());
                } else {
                    long count = messageCount.incrementAndGet();
                    if (count % 100 == 0) {
                        System.out.println("已发送 " + count + " 条弹幕");
                    }
                }
            });
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /**
     * 启动模拟器，按指定速率发送
     */
    public void start() {
        // 计算每条消息的间隔（微秒）
        long intervalMicros = 1_000_000L / MESSAGES_PER_SECOND;

        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(() -> {
            // 因为 scheduleAtFixedRate 是固定频率，如果任务执行时间过长可能会堆积，但这里每次只发一条，很快
            sendOneDanmaku();
        }, 0, intervalMicros, TimeUnit.MICROSECONDS);

        System.out.println("弹幕模拟器已启动，每秒发送 " + MESSAGES_PER_SECOND + " 条，共 " + TOTAL_ROOMS + " 个房间。");
        System.out.println("按 Enter 键停止...");
        try {
            System.in.read();
        } catch (Exception e) {
            e.printStackTrace();
        }
        scheduler.shutdown();
        producer.close();
        System.out.println("模拟器已停止，总计发送 " + messageCount.get() + " 条弹幕。");
    }

    public static void main(String[] args) {
        new DanmakuSimulator().start();
    }
}

