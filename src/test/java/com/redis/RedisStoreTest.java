package com.redis;

import com.redis.store.RedisStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RedisStoreTest {

    private RedisStore store;

    @BeforeEach
    void setUp() {
        store = new RedisStore();
    }

    @Test
    void setAndGet() {
        store.set("foo", "bar");
        assertEquals("bar", store.get("foo"));
    }

    @Test
    void getMissingKeyReturnsNull() {
        assertNull(store.get("nonexistent"));
    }

    @Test
    void overwriteExistingKey() {
        store.set("foo", "bar");
        store.set("foo", "baz");
        assertEquals("baz", store.get("foo"));
    }

    @Test
    void deleteExistingKey() {
        store.set("foo", "bar");
        assertTrue(store.delete("foo"));
        assertNull(store.get("foo"));
    }

    @Test
    void deleteMissingKeyReturnsFalse() {
        assertFalse(store.delete("nonexistent"));
    }

    @Test
    void existsReturnsTrueForPresentKey() {
        store.set("foo", "bar");
        assertTrue(store.exists("foo"));
    }

    @Test
    void existsReturnsFalseForMissingKey() {
        assertFalse(store.exists("nonexistent"));
    }

    @Test
    void keyExpiresAfterTtl() throws InterruptedException {
        store.setWithExpiry("foo", "bar", 1);  // expires in 1 second
        assertEquals("bar", store.get("foo")); // still there immediately

        Thread.sleep(1100);                    // wait 1.1 seconds

        assertNull(store.get("foo"));          // now gone
    }

    @Test
    void ttlReturnsMinusTwoForMissingKey() {
        assertEquals(-2, store.ttl("nonexistent"));
    }

    @Test
    void ttlReturnsMinusOneForKeyWithNoExpiry() {
        store.set("foo", "bar");
        assertEquals(-1, store.ttl("foo"));
    }

    @Test
    void ttlReturnsRemainingSeconds() throws InterruptedException {
        store.setWithExpiry("foo", "bar", 10);
        long ttl = store.ttl("foo");
        assertTrue(ttl > 0 && ttl <= 10);
    }

    @Test
    void expireAddsExpiryToExistingKey() throws InterruptedException {
        store.set("foo", "bar");
        assertTrue(store.expire("foo", 1));

        Thread.sleep(1100);

        assertNull(store.get("foo"));
    }

    @Test
    void expireReturnsFalseForMissingKey() {
        assertFalse(store.expire("nonexistent", 10));
    }

    @Test
    void persistRemovesExpiry() throws InterruptedException {
        store.setWithExpiry("foo", "bar", 1);
        assertTrue(store.persist("foo"));  // remove expiry

        Thread.sleep(1100);

        // key should still be there because expiry was removed
        assertEquals("bar", store.get("foo"));
    }

    @Test
    void dbSizeCountsKeys() {
        assertEquals(0, store.size());
        store.set("a", "1");
        store.set("b", "2");
        assertEquals(2, store.size());
    }

    @Test
    void flushAllClearsStore() {
        store.set("a", "1");
        store.set("b", "2");
        store.flushAll();
        assertEquals(0, store.size());
    }
}
