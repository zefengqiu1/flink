package com.worker1.worker1.flink.model;

import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@NoArgsConstructor
public class ImageViewEvent {
    private String eventId;
    private String userId;
    private String sessionId;
    private String deviceType;
    private String browser;
    private String os;
    private String imageId;
    private String imageTitle;
    private String country;
    private List<String> labels;
    private int viewDuration;
    private float scrollDepth;
    private long eventTimestamp;
}
