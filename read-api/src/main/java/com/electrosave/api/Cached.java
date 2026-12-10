package com.electrosave.api;

/** A value plus whether it came from Redis; surfaced as the X-Cache response header. */
public record Cached<T>(T value, boolean hit) {

    public String header() {
        return hit ? "HIT" : "MISS";
    }
}
