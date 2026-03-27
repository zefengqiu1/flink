package com.worker1.worker1.flink.model;

import lombok.Data;

@Data
public class ImageViewStats {
    private String imageId;
    private long pv;
    private long uv;
    private double avgDuration;
    private long windowStart;
    private long windowEnd;
}

