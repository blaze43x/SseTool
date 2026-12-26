package com.sse.registry;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;

import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import com.sse.config.SseProperties;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

/**
 * Registro centralizado de clientes SSE conectados para difundir eventos en tiempo real,
 * aplicar filtros opcionales por suscriptor y mantener las conexiones activas mediante heartbeats.
 *
 * @param <T> Tipo del payload enviado en los eventos SSE.
 */
public class SubscriberRegistry<T> {

    private record Subscriber<T>(SseEmitter emitter, Predicate<T> filter) {
    }

    private final String eventName;
    private final Function<T, String> idExtractor;
    private final long sseTimeoutMs;
    private final int heartbeatSeconds;
    private final ScheduledExecutorService scheduler;
    private final boolean ownsScheduler;
    private final Set<Subscriber<T>> subscribers = ConcurrentHashMap.newKeySet();
    private final List<Runnable> onLastDisconnectListeners = new CopyOnWriteArrayList<>();

    private volatile ScheduledFuture<?> heartbeatTask;

    /**
     * Crea un registro SSE a partir de {@link SseProperties}, sin extractor de ID
     * y con un executor interno daemon.
     *
     * @param properties Configuracion SSE.
     */
    public SubscriberRegistry(SseProperties properties) {
        this(properties, null, null);
    }

    /**
     * Crea un registro SSE a partir de {@link SseProperties}, permitiendo personalizar
     * el extractor de ID y el scheduler.
     *
     * @param properties  Configuracion SSE.
     * @param idExtractor Funcion opcional para extraer el {@code id} del evento SSE.
     * @param scheduler   Scheduler externo opcional; si es {@code null} se crea uno interno daemon.
     */
    public SubscriberRegistry(
            SseProperties properties,
            Function<T, String> idExtractor,
            ScheduledExecutorService scheduler) {
        this(
                Objects.requireNonNull(properties, "properties no puede ser nulo").getEventName(),
                idExtractor,
                properties.getSseTimeoutMs(),
                properties.getHeartbeatSeconds(),
                scheduler);
    }

    /**
     * Crea un registro SSE con timeout sin limite (0 ms), heartbeat cada 25 s
     * y un executor interno daemon.
     *
     * @param eventName Nombre del evento SSE emitido en cada broadcast.
     */
    public SubscriberRegistry(String eventName) {
        this(eventName, null, SseProperties.DEFAULT_SSE_TIMEOUT_MS, SseProperties.DEFAULT_HEARTBEAT_SECONDS, null);
    }

    /**
     * Crea un registro SSE con configuracion personalizada y un executor interno daemon.
     *
     * @param eventName        Nombre del evento SSE emitido en cada broadcast.
     * @param sseTimeoutMs     Timeout del {@link SseEmitter} en milisegundos (0 = sin limite).
     * @param heartbeatSeconds Intervalo de heartbeat en segundos (minimo 5 s).
     */
    public SubscriberRegistry(String eventName, long sseTimeoutMs, int heartbeatSeconds) {
        this(eventName, null, sseTimeoutMs, heartbeatSeconds, null);
    }

    /**
     * Crea un registro SSE completo, permitiendo personalizar el extractor de ID y el scheduler.
     *
     * @param eventName        Nombre del evento SSE emitido en cada broadcast.
     * @param idExtractor      Funcion opcional para extraer el {@code id} del evento SSE.
     * @param sseTimeoutMs     Timeout del {@link SseEmitter} en milisegundos (0 = sin limite).
     * @param heartbeatSeconds Intervalo de heartbeat en segundos (minimo 5 s).
     * @param scheduler        Scheduler externo opcional; si es {@code null} se crea uno interno daemon.
     */
    public SubscriberRegistry(
            String eventName,
            Function<T, String> idExtractor,
            long sseTimeoutMs,
            int heartbeatSeconds,
            ScheduledExecutorService scheduler) {
        if (eventName == null || eventName.isBlank()) {
            throw new IllegalArgumentException("eventName no puede ser nulo o vacio");
        }
        if (sseTimeoutMs < 0) {
            throw new IllegalArgumentException("sseTimeoutMs no puede ser negativo");
        }
        this.eventName = eventName;
        this.idExtractor = idExtractor;
        this.sseTimeoutMs = sseTimeoutMs;
        this.heartbeatSeconds = Math.max(SseProperties.MIN_HEARTBEAT_SECONDS, heartbeatSeconds);
        this.ownsScheduler = (scheduler == null);
        this.scheduler = (scheduler != null)
                ? scheduler
                : SseProperties.createDaemonScheduler("sse-heartbeat-" + eventName, 1);
    }

    /**
     * Inicia la tarea periodica de heartbeat si aun no esta activa.
     */
    @PostConstruct
    public synchronized void startHeartbeat() {
        if (heartbeatTask == null || heartbeatTask.isCancelled()) {
            heartbeatTask = scheduler.scheduleAtFixedRate(
                    this::heartbeat,
                    heartbeatSeconds,
                    heartbeatSeconds,
                    TimeUnit.SECONDS);
        }
    }

    /**
     * Detiene la tarea de heartbeat y libera el scheduler si fue creado internamente.
     */
    @PreDestroy
    public synchronized void stopHeartbeat() {
        if (heartbeatTask != null) {
            heartbeatTask.cancel(false);
            heartbeatTask = null;
        }
        if (ownsScheduler) {
            scheduler.shutdownNow();
        }
    }

    /**
     * Registra un nuevo cliente SSE sin filtro ni estado inicial.
     *
     * @return {@link SseEmitter} asociado al cliente.
     */
    public SseEmitter register() {
        return register(null, List.of());
    }

    /**
     * Registra un nuevo cliente SSE y le envia un estado inicial si no es {@code null}.
     *
     * @param initialData Estado inicial opcional a enviar tras conectar.
     * @return {@link SseEmitter} asociado al cliente.
     */
    public SseEmitter register(T initialData) {
        return register(null, initialData != null ? List.of(initialData) : List.of());
    }

    /**
     * Registra un nuevo cliente SSE y le envia una lista inicial de eventos (replay).
     *
     * @param replay Lista opcional de eventos previos a reenviar.
     * @return {@link SseEmitter} asociado al cliente.
     */
    public SseEmitter register(List<T> replay) {
        return register(null, replay);
    }

    /**
     * Registra un nuevo cliente SSE con un filtro por suscriptor y un estado inicial opcional.
     *
     * @param filter      Predicado opcional para filtrar eventos; {@code null} acepta todos.
     * @param initialData Estado inicial opcional a enviar tras conectar.
     * @return {@link SseEmitter} asociado al cliente.
     */
    public SseEmitter register(Predicate<T> filter, T initialData) {
        return register(filter, initialData != null ? List.of(initialData) : List.of());
    }

    /**
     * Registra un nuevo cliente SSE con un filtro opcional y una lista de eventos de replay.
     *
     * @param filter Predicado opcional para filtrar eventos; {@code null} acepta todos.
     * @param replay Lista opcional de eventos previos a reenviar al cliente.
     * @return {@link SseEmitter} asociado al cliente.
     */
    public SseEmitter register(Predicate<T> filter, List<T> replay) {
        SseEmitter emitter = createEmitter(sseTimeoutMs);
        Predicate<T> effectiveFilter = (filter != null) ? filter : payload -> true;
        Subscriber<T> subscriber = new Subscriber<>(emitter, effectiveFilter);
        subscribers.add(subscriber);

        Runnable cleanup = () -> removeSubscriber(subscriber);
        emitter.onCompletion(cleanup);
        emitter.onTimeout(cleanup);
        emitter.onError(e -> cleanup.run());

        send(subscriber, SseEmitter.event().name("connected").data("ok"));
        if (replay != null) {
            replay.stream()
                    .filter(Objects::nonNull)
                    .filter(effectiveFilter)
                    .forEach(item -> send(subscriber, buildEvent(item)));
        }
        return emitter;
    }

    /**
     * Difunde un evento a todos los suscriptores cuyo filtro acepte el payload.
     *
     * @param payload Datos a difundir; si es {@code null}, no se realiza ninguna accion.
     */
    public void broadcast(T payload) {
        if (payload == null) {
            return;
        }
        SseEmitter.SseEventBuilder event = buildEvent(payload);
        for (Subscriber<T> subscriber : subscribers) {
            if (subscriber.filter().test(payload)) {
                send(subscriber, event);
            }
        }
    }

    /**
     * Registra un listener que se ejecuta cuando se desconecta el ultimo suscriptor activo.
     *
     * @param listener Accion a ejecutar cuando {@link #count()} pasa a 0.
     */
    public void onLastDisconnect(Runnable listener) {
        if (listener != null) {
            onLastDisconnectListeners.add(listener);
        }
    }

    /**
     * Devuelve la cantidad actual de suscriptores conectados.
     *
     * @return Numero de suscriptores activos.
     */
    public int count() {
        return subscribers.size();
    }

    /**
     * Envia un comentario de heartbeat a todos los suscriptores conectados.
     */
    public void heartbeat() {
        SseEmitter.SseEventBuilder hbEvent = SseEmitter.event().comment("hb");
        for (Subscriber<T> subscriber : subscribers) {
            send(subscriber, hbEvent);
        }
    }

    /**
     * Crea la instancia de {@link SseEmitter}. Puede sobrescribirse en tests.
     *
     * @param timeoutMs Timeout en milisegundos.
     * @return Nueva instancia de {@link SseEmitter}.
     */
    protected SseEmitter createEmitter(long timeoutMs) {
        return new SseEmitter(timeoutMs);
    }

    private SseEmitter.SseEventBuilder buildEvent(T payload) {
        SseEmitter.SseEventBuilder builder = SseEmitter.event()
                .name(eventName)
                .data(payload, MediaType.APPLICATION_JSON);
        if (idExtractor != null) {
            String id = idExtractor.apply(payload);
            if (id != null) {
                builder.id(id);
            }
        }
        return builder;
    }

    /**
     * Envia un evento SSE a un suscriptor, eliminandolo si la operacion falla.
     *
     * @param subscriber Suscriptor destinatario.
     * @param event      Evento a enviar.
     */
    private void send(Subscriber<T> subscriber, SseEmitter.SseEventBuilder event) {
        synchronized (subscriber.emitter()) {
            try {
                subscriber.emitter().send(event);
            } catch (IOException | IllegalStateException e) {
                removeSubscriber(subscriber);
                try {
                    subscriber.emitter().complete();
                } catch (Exception ignored) {
                    // El cliente ya cerro la conexion
                }
            }
        }
    }

    /**
     * Elimina un suscriptor del registro.
     *
     * @param subscriber Suscriptor a eliminar.
     */
    private void removeSubscriber(Subscriber<T> subscriber) {
        if (subscribers.remove(subscriber) && subscribers.isEmpty()) {
            for (Runnable listener : onLastDisconnectListeners) {
                try {
                    listener.run();
                } catch (Exception ignored) {
                }
            }
        }
    }
}
