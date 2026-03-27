package com.worker1.worker1.flink.model;

import java.util.HashSet;
import java.util.Set;

public class ImageViewAccumulator {
    public String imageId;
    public long pv = 0;
    public Set<String> userIds = new HashSet<>();
    public long totalDuration = 0;
    public long windowStart = 0;
    public long windowEnd = 0;
}
