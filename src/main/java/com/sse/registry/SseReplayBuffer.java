package com.sse.registry;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.function.Predicate;

/**
 * Buffer circular en memoria para conservar los ultimos {@code N} eventos SSE
 * y reenviarlos (replay) a nuevos suscriptores.
 *
 * @param <T> Tipo del payload almacenado.
 */
public class SseReplayBuffer<T> {

    private final int maxSize;
    private final Deque<T> events = new ArrayDeque<>();

    /**
     * Crea un buffer circular con capacidad maxima.
     *
     * @param maxSize Cantidad maxima de eventos en memoria (minimo 1).
     */
    public SseReplayBuffer(int maxSize) {
        this.maxSize = Math.max(1, maxSize);
    }

    /**
     * Agrega un evento al buffer; si supera la capacidad maxima, descarta el mas antiguo.
     *
     * @param event Evento a guardar; si es {@code null}, se ignora.
     */
    public synchronized void add(T event) {
        if (event == null) {
            return;
        }
        events.addLast(event);
        while (events.size() > maxSize) {
            events.removeFirst();
        }
    }

    /**
     * Devuelve hasta {@code limit} eventos recientes en orden cronologico.
     *
     * @param limit Cantidad maxima de eventos a devolver.
     * @return Lista con los eventos recientes.
     */
    public List<T> recent(int limit) {
        return recent(limit, null);
    }

    /**
     * Devuelve hasta {@code limit} eventos recientes que cumplan el filtro, en orden cronologico.
     *
     * @param limit  Cantidad maxima de eventos a devolver.
     * @param filter Predicado opcional de filtrado; {@code null} acepta todos.
     * @return Lista con los eventos recientes filtrados.
     */
    public synchronized List<T> recent(int limit, Predicate<T> filter) {
        if (limit <= 0 || events.isEmpty()) {
            return List.of();
        }
        Predicate<T> effectiveFilter = (filter != null) ? filter : item -> true;
        List<T> result = new ArrayList<>();
        var iterator = events.descendingIterator();
        while (iterator.hasNext() && result.size() < limit) {
            T event = iterator.next();
            if (effectiveFilter.test(event)) {
                result.add(event);
            }
        }
        Collections.reverse(result);
        return result;
    }

    /**
     * Devuelve la cantidad actual de eventos almacenados.
     *
     * @return Numero de eventos en memoria.
     */
    public synchronized int size() {
        return events.size();
    }

    /**
     * Vacia el buffer por completo.
     */
    public synchronized void clear() {
        events.clear();
    }
}
