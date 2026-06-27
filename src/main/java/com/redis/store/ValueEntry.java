package com.redis.store;

public class ValueEntry {

    public final Object value;
    public final long expiresAt;  // milliseconds epoch; -1 means no expiry

    public ValueEntry(Object value, long expiresAt) {
        this.value = value;
        this.expiresAt = expiresAt;
    }

    public boolean isExpired() {
        return expiresAt != -1 && System.currentTimeMillis() > expiresAt;
    }
}
