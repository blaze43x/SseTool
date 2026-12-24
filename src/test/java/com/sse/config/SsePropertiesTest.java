package com.sse.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.ScheduledExecutorService;

import org.junit.jupiter.api.Test;

import com.sse.registry.SubscriberRegistry;

class SsePropertiesTest {

    @Test
    void defaultsAndClampingAreApplied() {
        SseProperties props = new SseProperties();
        assertEquals("message", props.getEventName());
        assertEquals(0L, props.getSseTimeoutMs());
        assertEquals(25, props.getHeartbeatSeconds());

        props.setHeartbeatSeconds(1);
        assertEquals(5, props.getHeartbeatSeconds());
    }

    @Test
    void builderCreatesValidPropertiesAndRegistry() {
        SseProperties props = SseProperties.builder()
                .eventName("cola-mp3")
                .sseTimeoutMs(30_000L)
                .heartbeatSeconds(15)
                .build();

        assertEquals("cola-mp3", props.getEventName());
        assertEquals(30_000L, props.getSseTimeoutMs());
        assertEquals(15, props.getHeartbeatSeconds());

        SubscriberRegistry<String> registry = new SubscriberRegistry<>(props);
        assertEquals(0, registry.count());
    }

    @Test
    void validatesInvalidValues() {
        SseProperties props = new SseProperties();
        assertThrows(IllegalArgumentException.class, () -> props.setEventName("  "));
        assertThrows(IllegalArgumentException.class, () -> props.setSseTimeoutMs(-5L));
        assertThrows(NullPointerException.class, () -> new SubscriberRegistry<String>((SseProperties) null));
    }

    @Test
    void createDaemonSchedulerCreatesDaemonThreads() throws Exception {
        ScheduledExecutorService scheduler = SseProperties.createDaemonScheduler("test-sse", 2);
        try {
            Boolean isDaemon = scheduler.submit(() -> Thread.currentThread().isDaemon()).get();
            String name = scheduler.submit(() -> Thread.currentThread().getName()).get();
            assertTrue(isDaemon);
            assertTrue(name.startsWith("test-sse-"));
        } finally {
            scheduler.shutdownNow();
        }
    }
}
