package com.worker1.worker1.flink.model;


import lombok.AllArgsConstructor;
import lombok.Data;
import java.io.Serializable;
import java.util.List;

@Data
@AllArgsConstructor
public class UserRankResult implements Serializable {
    private String roomId;
    private List<UserCount> topUsers;
    private Long windowStart;
}