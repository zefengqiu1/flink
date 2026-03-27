package com.worker1.worker1.flink.model;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
public class PageViewEvent {
    private String eventId;
    private String userId;
    private String sessionId;
    private String deviceType;
    private String browser;
    private String os;
    private String screenResolution;
    private String pageType;
    private String pageUrl;
    private String referrer;
    private long eventTimestamp;
}
