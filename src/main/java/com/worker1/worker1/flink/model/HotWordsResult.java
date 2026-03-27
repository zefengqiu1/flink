package com.worker1.worker1.flink.model;


import lombok.AllArgsConstructor;
import lombok.Data;
import java.io.Serializable;
import java.util.List;

@Data
@AllArgsConstructor
public class HotWordsResult implements Serializable {
    private String roomId;
    private List<String> topHotWords;
    private Long windowStart;   // 窗口起始时间戳（毫秒）
}
