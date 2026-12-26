# SSE Tool

Librería utilitaria en Java 17 para centralizar el registro de suscriptores **Server-Sent Events (SSE)**, difusión de eventos, filtros por cliente, *replay* en memoria y *heartbeats* en aplicaciones Spring MVC.

## Características

- **`SubscriberRegistry<T>`** (`com.sse.registry.SubscriberRegistry`):
  - Registro de clientes `SseEmitter` con limpieza automática en `onCompletion`, `onTimeout` y `onError`.
  - Envío automático del evento inicial `"connected"` (`"ok"`), con soporte opcional para estado inicial o lista de *replay*.
  - Difusión (`broadcast`) segura por hilo, con extractor opcional de `id` de evento y filtrado por suscriptor mediante `Predicate<T>`.
  - *Heartbeats* periódicos (`: hb`) mediante `@PostConstruct` / `@PreDestroy`, con `ScheduledExecutorService` externo o uno interno *daemon*.
  - Listener opcional `onLastDisconnect(Runnable)` que se ejecuta cuando se desconecta el último suscriptor activo.
- **`SseProperties`** (`com.sse.config.SseProperties`):
  - Propiedades configurables (`eventName`, `sseTimeoutMs`, `heartbeatSeconds` con mínimo de `5 s`) compatibles con `@ConfigurationProperties` o `SseProperties.builder()`.
  - Método utilitario `createDaemonScheduler(String threadNamePrefix, int poolSize)` para crear pools *daemon* compartidos.
- **`SseReplayBuffer<T>`** (`com.sse.registry.SseReplayBuffer`):
  - Buffer circular en memoria para conservar los últimos `N` eventos y consultarlos con filtro opcional al conectar nuevos clientes.
- **`SseEventDto<T>`** (`com.sse.dto.SseEventDto`):
  - Envoltorio estándar (`type`, `source`, `data`) para emitir payloads SSE homogéneos mediante `SseEventDto.of(type, source, data)`.

## Requisitos

- Java 17+
- Spring WebMVC (`spring-webmvc` provisto por la aplicación consumidora)
- Jakarta Annotations (`jakarta.annotation-api` provisto por la aplicación consumidora)

## Instalación local

Compila, ejecuta las pruebas e instala el artefacto en tu repositorio Maven local (`~/.m2`):

```bash
mvn clean install
```

Luego agrega la dependencia en el `pom.xml` de tu servicio:

```xml
<dependency>
    <groupId>com.sse</groupId>
    <artifactId>sse-tool</artifactId>
    <version>1.2.0</version>
</dependency>
```

## Uso rápido

### 1. Registro básico con estado inicial

```java
@Configuration
public class SseConfig {

    @Bean
    public SubscriberRegistry<MiEventoDto> miSubscriberRegistry() {
        SseProperties props = SseProperties.builder()
                .eventName("mi-evento")
                .sseTimeoutMs(0L)
                .heartbeatSeconds(15)
                .build();
        return new SubscriberRegistry<>(props);
    }
}
```

En tu servicio o fachada:

```java
// Suscribir un cliente enviando el estado actual (opcional)
public SseEmitter suscribir() {
    return registry.register(estadoActual());
}

// Difundir un evento a todos los clientes conectados
public void notificar(MiEventoDto evento) {
    registry.broadcast(evento);
}
```

### 2. Con filtro por suscriptor, ID de evento y replay

```java
@Bean
public SubscriberRegistry<MensajeDto> chatSubscriberRegistry(ScheduledExecutorService scheduler) {
    SseProperties props = SseProperties.builder()
            .eventName("chat")
            .sseTimeoutMs(0L)
            .heartbeatSeconds(25)
            .build();
    return new SubscriberRegistry<>(props, MensajeDto::getId, scheduler);
}

@Bean
public SseReplayBuffer<MensajeDto> chatReplayBuffer() {
    return new SseReplayBuffer<>(200);
}
```

Al suscribir un cliente con filtro y *replay*:

```java
Predicate<MensajeDto> filtro = msg -> plataformas.isEmpty() || plataformas.contains(msg.getPlataforma());
List<MensajeDto> previos = replayBuffer.recent(50, filtro);
return registry.register(filtro, previos);
```

### 3. Envoltorio estándar con `SseEventDto<T>`

```java
SseEventDto<MiPayloadDto> evento = SseEventDto.of("ACTUALIZACION", "mi-servicio", payload);
registry.broadcast(evento);
```

## Pruebas

```bash
mvn test
```
