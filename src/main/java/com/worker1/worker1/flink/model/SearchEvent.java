package com.worker1.worker1.flink.model;

import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@NoArgsConstructor
public class SearchEvent {
    private String eventId;
    private String userId;
    private String sessionId;
    private String deviceType;
    private String keyword;
    private int resultCount;
    private List<String> clickedResults;
    private List<Integer> clickPositions;
    private String sortType;
    private String filterCountry;
    private long eventTimestamp;
}
