package com.redis.store;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class RedisStore {

    private static final Logger log = LoggerFactory.getLogger(RedisStore.class);
    private static final int MAX_KEYS = 100_000;

    private final ConcurrentHashMap<String, ValueEntry> store = new ConcurrentHashMap<>();

    public RedisStore() {
        startExpiryCleanup();
    }

    // SET foo bar
    public void set(String key, String value) {
        evictIfFull();
        store.put(key, new ValueEntry(value, -1));
    }

    // SET foo bar EX 10
    public void setWithExpiry(String key, String value, long seconds) {
        evictIfFull();
        long expiresAt = System.currentTimeMillis() + (seconds * 1000);
        store.put(key, new ValueEntry(value, expiresAt));
    }

    // GET foo — returns null if key doesn't exist or is expired
    public String get(String key) {
        ValueEntry entry = store.get(key);
        if (entry == null) return null;

        if (entry.isExpired()) {
            store.remove(key);
            return null;
        }

        return (String) entry.value;
    }

    // DEL foo — returns true if key existed and was deleted
    public boolean delete(String key) {
        return store.remove(key) != null;
    }

    // EXISTS foo
    public boolean exists(String key) {
        return get(key) != null;
    }

    // TTL foo — returns seconds remaining, -1 if no expiry, -2 if key not found
    public long ttl(String key) {
        ValueEntry entry = store.get(key);
        if (entry == null || entry.isExpired()) return -2;
        if (entry.expiresAt == -1) return -1;

        return (entry.expiresAt - System.currentTimeMillis()) / 1000;
    }

    // EXPIRE foo 10 — sets expiry on an existing key
    public boolean expire(String key, long seconds) {
        ValueEntry entry = store.get(key);
        if (entry == null || entry.isExpired()) return false;

        long expiresAt = System.currentTimeMillis() + (seconds * 1000);
        store.put(key, new ValueEntry(entry.value, expiresAt));
        return true;
    }

    // PERSIST foo — removes expiry from a key
    public boolean persist(String key) {
        ValueEntry entry = store.get(key);
        if (entry == null || entry.isExpired()) return false;

        store.put(key, new ValueEntry(entry.value, -1));
        return true;
    }

    // DBSIZE — returns number of keys currently in store
    public int size() {
        return store.size();
    }

    // FLUSHALL — deletes everything
    public void flushAll() {
        store.clear();
    }

    // Removes a random key when store is full.
    // Phase 2 will replace this with proper LRU eviction.
    private void evictIfFull() {
        if (store.size() >= MAX_KEYS) {
            String anyKey = store.keys().nextElement();
            store.remove(anyKey);
            log.warn("Store full — evicted key: {}", anyKey);
        }
    }

    // Background thread: samples 20 random keys every 100ms and deletes expired ones.
    // Without this, expired keys stay in memory until someone reads them.
    private void startExpiryCleanup() {
        Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "expiry-cleanup");
            t.setDaemon(true);  // doesn't prevent JVM shutdown
            return t;
        }).scheduleAtFixedRate(() -> {
            List<String> keys = new ArrayList<>(store.keySet());
            int sampleSize = Math.min(20, keys.size());

            for (int i = 0; i < sampleSize; i++) {
                String key = keys.get(i);
                ValueEntry entry = store.get(key);
                if (entry != null && entry.isExpired()) {
                    store.remove(key);
                }
            }
        }, 0, 100, TimeUnit.MILLISECONDS);
    }
}
