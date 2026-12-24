package com.sse.config;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Propiedades de configuracion para un {@link com.sse.registry.SubscriberRegistry}.
 * Puede usarse directamente, mediante {@link #builder()}, o enlazarse con
 * {@code @ConfigurationProperties} en aplicaciones Spring Boot.
 */
public class SseProperties {

    public static final long DEFAULT_SSE_TIMEOUT_MS = 0L;
    public static final int DEFAULT_HEARTBEAT_SECONDS = 25;
    public static final int MIN_HEARTBEAT_SECONDS = 5;

    private String eventName = "message";
    private long sseTimeoutMs = DEFAULT_SSE_TIMEOUT_MS;
    private int heartbeatSeconds = DEFAULT_HEARTBEAT_SECONDS;

    public SseProperties() {
    }

    public SseProperties(String eventName) {
        setEventName(eventName);
    }

    public SseProperties(String eventName, long sseTimeoutMs, int heartbeatSeconds) {
        setEventName(eventName);
        setSseTimeoutMs(sseTimeoutMs);
        setHeartbeatSeconds(heartbeatSeconds);
    }

    public String getEventName() {
        return eventName;
    }

    public void setEventName(String eventName) {
        if (eventName == null || eventName.isBlank()) {
            throw new IllegalArgumentException("eventName no puede ser nulo o vacio");
        }
        this.eventName = eventName;
    }

    public long getSseTimeoutMs() {
        return sseTimeoutMs;
    }

    public void setSseTimeoutMs(long sseTimeoutMs) {
        if (sseTimeoutMs < 0) {
            throw new IllegalArgumentException("sseTimeoutMs no puede ser negativo");
        }
        this.sseTimeoutMs = sseTimeoutMs;
    }

    public int getHeartbeatSeconds() {
        return heartbeatSeconds;
    }

    public void setHeartbeatSeconds(int heartbeatSeconds) {
        this.heartbeatSeconds = Math.max(MIN_HEARTBEAT_SECONDS, heartbeatSeconds);
    }

    /**
     * Crea un {@link ScheduledExecutorService} con hilos daemon nombrados,
     * util para compartir un pool entre heartbeats SSE y otras tareas periodicas.
     *
     * @param threadNamePrefix Prefijo para el nombre de los hilos.
     * @param poolSize         Cantidad de hilos del pool (minimo 1).
     * @return Instancia de {@link ScheduledExecutorService}.
     */
    public static ScheduledExecutorService createDaemonScheduler(String threadNamePrefix, int poolSize) {
        String prefix = (threadNamePrefix == null || threadNamePrefix.isBlank())
                ? "sse-scheduler"
                : threadNamePrefix;
        int size = Math.max(1, poolSize);
        AtomicInteger counter = new AtomicInteger(1);
        return Executors.newScheduledThreadPool(size, runnable -> {
            String name = size == 1 ? prefix : prefix + "-" + counter.getAndIncrement();
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        });
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private final SseProperties properties = new SseProperties();

        private Builder() {
        }

        public Builder eventName(String eventName) {
            properties.setEventName(eventName);
            return this;
        }

        public Builder sseTimeoutMs(long sseTimeoutMs) {
            properties.setSseTimeoutMs(sseTimeoutMs);
            return this;
        }

        public Builder heartbeatSeconds(int heartbeatSeconds) {
            properties.setHeartbeatSeconds(heartbeatSeconds);
            return this;
        }

        public SseProperties build() {
            return new SseProperties(
                    properties.getEventName(),
                    properties.getSseTimeoutMs(),
                    properties.getHeartbeatSeconds());
        }
    }
}
