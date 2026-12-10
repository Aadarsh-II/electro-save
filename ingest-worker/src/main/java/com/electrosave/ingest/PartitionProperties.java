package com.electrosave.ingest;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param daysAhead      daily partitions kept ready ahead of today
 * @param retentionDays  raw readings older than this are removed by dropping whole partitions;
 *                       hourly rollups are kept
 */
@ConfigurationProperties("electrosave.partitions")
public record PartitionProperties(
        @DefaultValue("3") int daysAhead,
        @DefaultValue("30") int retentionDays) {
}
