package com.sse.registry;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.junit.jupiter.api.Test;

class SseReplayBufferTest {

    @Test
    void keepsAtMostMaxSizeInChronologicalOrder() {
        SseReplayBuffer<String> buffer = new SseReplayBuffer<>(3);
        buffer.add("a");
        buffer.add("b");
        buffer.add("c");
        buffer.add("d");
        buffer.add(null);

        assertEquals(3, buffer.size());
        assertEquals(List.of("b", "c", "d"), buffer.recent(10));
        assertEquals(List.of("c", "d"), buffer.recent(2));
    }

    @Test
    void filtersRecentEventsAndHandlesClear() {
        SseReplayBuffer<String> buffer = new SseReplayBuffer<>(5);
        buffer.add("twitch:1");
        buffer.add("tiktok:2");
        buffer.add("twitch:3");
        buffer.add("youtube:4");

        assertEquals(List.of("twitch:1", "twitch:3"), buffer.recent(5, s -> s.startsWith("twitch:")));
        assertEquals(List.of(), buffer.recent(0));

        buffer.clear();
        assertEquals(0, buffer.size());
        assertEquals(List.of(), buffer.recent(5));
    }
}
