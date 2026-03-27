package com.worker1.worker1.flink.model;


import lombok.Data;
import java.io.Serializable;

@Data
public class Danmaku implements Serializable {
    private String roomId;
    private String userId;
    private String content;
    private Long timestamp;   // 毫秒时间戳
}
