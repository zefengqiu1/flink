package com.worker1.worker1.flink.model;


import lombok.AllArgsConstructor;
import lombok.Data;
import java.io.Serializable;

@Data
@AllArgsConstructor
public class UserCount implements Serializable {
    private String userId;
    private Long count;
}
