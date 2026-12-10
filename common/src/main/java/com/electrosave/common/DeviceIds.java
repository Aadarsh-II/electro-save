package com.electrosave.common;

import java.util.regex.Pattern;

public final class DeviceIds {

    /** Matches the MySQL column width and keeps ids safe to embed in MQTT topics and Redis keys. */
    private static final Pattern VALID = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");

    private DeviceIds() {
    }

    public static boolean isValid(String deviceId) {
        return deviceId != null && VALID.matcher(deviceId).matches();
    }
}
