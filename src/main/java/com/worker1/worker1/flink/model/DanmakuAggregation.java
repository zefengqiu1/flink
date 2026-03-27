package com.worker1.worker1.flink.model;

import lombok.Data;
import java.util.List;

@Data
public class DanmakuAggregation {
    private String roomId;
    private Long windowStart;
    private Long windowEnd;
    private Long pv;
    private Long uv;
    private List<String> topHotWords;
    private List<UserCount> topUsers;



    // 有参构造函数
    public DanmakuAggregation(String roomId, Long windowStart, Long windowEnd, Long pv, Long uv,
                              List<String> topHotWords, List<UserCount> topUsers) {
        this.roomId = roomId;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.pv = pv;
        this.uv = uv;
        this.topHotWords = topHotWords;
        this.topUsers = topUsers;
    }
}