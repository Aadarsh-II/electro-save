package com.electrosave.ingest;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param maxFutureSkew    readings stamped further ahead than this (device clock drift) are rejected
 * @param maxLateness      readings older than this are rejected; keep it below the partition retention
 * @param insertChunkSize  rows per multi-row INSERT statement
 * @param rollupChunkSize  hour buckets recomputed per INSERT ... SELECT statement
 * @param latestTtl        TTL of the write-through "latest state" key; bounds staleness if a write is missed
 */
@ConfigurationProperties("electrosave.ingest")
public record IngestProperties(
        @DefaultValue("5m") Duration maxFutureSkew,
        @DefaultValue("7d") Duration maxLateness,
        @DefaultValue("1000") int insertChunkSize,
        @DefaultValue("200") int rollupChunkSize,
        @DefaultValue("1h") Duration latestTtl) {
}
