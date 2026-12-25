package com.sse.dto;

import java.util.Objects;

/**
 * Envoltorio estandar para eventos emitidos por SSE.
 *
 * @param <T> Tipo del payload contenido en {@code data}.
 */
public class SseEventDto<T> {

    private String type;
    private String source;
    private T data;

    public SseEventDto() {
    }

    public SseEventDto(String type, String source, T data) {
        this.type = type;
        this.source = source;
        this.data = data;
    }

    public static <T> SseEventDto<T> of(String type, String source, T data) {
        return new SseEventDto<>(type, source, data);
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public T getData() {
        return data;
    }

    public void setData(T data) {
        this.data = data;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SseEventDto<?> that)) {
            return false;
        }
        return Objects.equals(type, that.type)
                && Objects.equals(source, that.source)
                && Objects.equals(data, that.data);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, source, data);
    }

    @Override
    public String toString() {
        return "SseEventDto{"
                + "type='" + type + '\''
                + ", source='" + source + '\''
                + ", data=" + data
                + '}';
    }
}
