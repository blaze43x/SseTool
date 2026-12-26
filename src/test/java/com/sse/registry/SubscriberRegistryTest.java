package com.sse.registry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter.DataWithMediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

class SubscriberRegistryTest {

    private static class RecordingEmitter extends SseEmitter {
        final List<Set<DataWithMediaType>> sentEvents = new ArrayList<>();
        boolean failOnNextSend = false;
        boolean completed = false;

        RecordingEmitter(Long timeout) {
            super(timeout);
        }

        @Override
        public void send(SseEventBuilder builder) throws IOException {
            if (failOnNextSend) {
                throw new IOException("connection closed");
            }
            sentEvents.add(builder.build());
        }

        @Override
        public synchronized void complete() {
            completed = true;
            super.complete();
        }
    }

    private static class TestRegistry<T> extends SubscriberRegistry<T> {
        final List<RecordingEmitter> createdEmitters = new ArrayList<>();

        TestRegistry(String eventName) {
            super(eventName);
        }

        TestRegistry(String eventName, ScheduledExecutorService scheduler) {
            super(eventName, item -> "id-" + item, 0L, 10, scheduler);
        }

        @Override
        protected SseEmitter createEmitter(long timeoutMs) {
            RecordingEmitter emitter = new RecordingEmitter(timeoutMs);
            createdEmitters.add(emitter);
            return emitter;
        }
    }

    @Test
    void validatesConstructorArguments() {
        assertThrows(IllegalArgumentException.class, () -> new SubscriberRegistry<String>(" "));
        assertThrows(IllegalArgumentException.class, () -> new SubscriberRegistry<String>("chat", -1L, 10));
    }

    @Test
    void registerWithInitialDataSendsConnectedAndInitialEvent() {
        TestRegistry<String> registry = new TestRegistry<>("channel-update");

        registry.register("initial-state");

        assertEquals(1, registry.count());
        RecordingEmitter emitter = registry.createdEmitters.get(0);
        assertEquals(2, emitter.sentEvents.size());
    }

    @Test
    void registerWithNullInitialDataSendsOnlyConnected() {
        TestRegistry<String> registry = new TestRegistry<>("cola-mp3");

        registry.register((String) null);

        assertEquals(1, registry.count());
        RecordingEmitter emitter = registry.createdEmitters.get(0);
        assertEquals(1, emitter.sentEvents.size());
    }

    @Test
    void broadcastAppliesPerSubscriberFilterAndReplay() {
        TestRegistry<String> registry = new TestRegistry<>("chat");

        registry.register(msg -> msg.startsWith("twitch:"), List.of("twitch:hola", "youtube:ignorar"));
        registry.register(List.of("youtube:uno"));

        assertEquals(2, registry.count());
        RecordingEmitter twitchOnly = registry.createdEmitters.get(0);
        RecordingEmitter allPlatforms = registry.createdEmitters.get(1);

        assertEquals(2, twitchOnly.sentEvents.size());
        assertEquals(2, allPlatforms.sentEvents.size());

        registry.broadcast("youtube:nuevo");
        assertEquals(2, twitchOnly.sentEvents.size());
        assertEquals(3, allPlatforms.sentEvents.size());

        registry.broadcast(null);
        assertEquals(3, allPlatforms.sentEvents.size());
    }

    @Test
    void failedSendRemovesSubscriberAndCompletesEmitter() {
        TestRegistry<String> registry = new TestRegistry<>("channel-update");
        registry.register();
        RecordingEmitter emitter = registry.createdEmitters.get(0);

        emitter.failOnNextSend = true;
        registry.broadcast("update");

        assertEquals(0, registry.count());
        assertTrue(emitter.completed);
    }

    @Test
    void externalSchedulerIsNotShutDownOnStopHeartbeat() {
        ScheduledExecutorService external = Executors.newSingleThreadScheduledExecutor();
        try {
            TestRegistry<String> registry = new TestRegistry<>("chat", external);
            registry.startHeartbeat();
            registry.stopHeartbeat();
            assertEquals(false, external.isShutdown());
        } finally {
            external.shutdownNow();
        }
    }

    @Test
    void onLastDisconnectFiresOnlyWhenLastSubscriberLeaves() {
        TestRegistry<String> registry = new TestRegistry<>("mp3service");
        int[] calls = {0};
        registry.onLastDisconnect(() -> calls[0]++);

        registry.register();
        registry.register();
        assertEquals(2, registry.count());

        RecordingEmitter first = registry.createdEmitters.get(0);
        RecordingEmitter second = registry.createdEmitters.get(1);

        first.failOnNextSend = true;
        registry.broadcast("uno");
        assertEquals(1, registry.count());
        assertEquals(0, calls[0]);

        second.failOnNextSend = true;
        registry.broadcast("dos");
        assertEquals(0, registry.count());
        assertEquals(1, calls[0]);
    }
}
