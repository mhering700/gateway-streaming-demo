# Gateway Streaming Demo

Minimal Java 21 Spring Boot 4.0.5 WebFlux application for testing whether an HTTP gateway streams traffic end to end or buffers it.

## Features

- Maven-based Spring Boot 4.0.5 WebFlux app
- Reactor Netty runtime
- HTTP/1.1 and HTTP/2 enabled
- TLS enabled for local testing with a self-signed certificate
- Swagger UI / OpenAPI docs
- No database, no security, no Lombok
- Streaming request and response logging
- Lifecycle logging for completion, cancellation, and errors
- Integration tests with `WebTestClient`

## Endpoints

- `GET /actuator/health` - Actuator health payload
- `GET /stream/text` - SSE stream, one item per second, optional `?count=N` and `?duration=5s`
- `GET /stream/ndjson` - NDJSON stream, one object per second, optional `?count=N` and `?duration=5s`
- `POST /stream/echo` - accepts a streamed `Flux<String>` body and streams transformed chunks back
- `POST /stream/aggregate` - accepts a streamed `Flux<String>` body and returns an aggregated summary

## Run

```bash
mvn spring-boot:run
```

The app starts on `https://localhost:8443`.

## TLS and HTTP/2

HTTP/2 is enabled in [src/main/resources/application.yml](/home/user1/DATA/ubuntu/workspace/upstream-app/src/main/resources/application.yml). The application uses a local self-signed certificate stored under `src/main/resources/tls`.

Because the certificate is self-signed, use `curl -k`.

## Swagger / OpenAPI

- OpenAPI JSON: `https://localhost:8443/v3/api-docs`
- Swagger UI: `https://localhost:8443/swagger-ui/index.html`

## curl examples

Use `-N` for streaming responses so `curl` does not buffer output locally.

### Health

```bash
curl -k --http1.1 https://localhost:8443/actuator/health
curl -k --http2 https://localhost:8443/actuator/health
```

### SSE over HTTP/1.1

```bash
curl -k -N --http1.1 https://localhost:8443/stream/text
```

Expected behavior: one `data:` event per second.

Finite example:

```bash
curl -k -N --http1.1 "https://localhost:8443/stream/text?count=5"
```

Expected behavior: 5 events, then the response completes.

Duration example:

```bash
curl -k -N --http1.1 "https://localhost:8443/stream/text?duration=5s"
```

Expected behavior: the stream runs for about 5 seconds and then completes.

### SSE over HTTP/2

```bash
curl -k -N --http2 https://localhost:8443/stream/text
```

Expected behavior: one `data:` event per second.

### NDJSON over HTTP/1.1

```bash
curl -k -N --http1.1 https://localhost:8443/stream/ndjson
```

Expected behavior: one JSON object line per second.

### NDJSON over HTTP/2

```bash
curl -k -N --http2 https://localhost:8443/stream/ndjson
```

Finite example:

```bash
curl -k -N --http2 "https://localhost:8443/stream/ndjson?count=3"
```

Duration example:

```bash
curl -k -N --http2 "https://localhost:8443/stream/ndjson?duration=5s"
```

### Echo streamed request body over HTTP/1.1

```bash
{ printf 'alpha\n'; sleep 1; printf 'beta\n'; sleep 1; printf 'gamma\n'; } | \
curl -k -N --http1.1 \
  -H 'Content-Type: text/plain' \
  --data-binary @- \
  https://localhost:8443/stream/echo
```

Expected behavior: each transformed line returns shortly after it is sent.

### Echo streamed request body over HTTP/2

```bash
{ printf 'alpha\n'; sleep 1; printf 'beta\n'; sleep 1; printf 'gamma\n'; } | \
curl -k -N --http2 \
  -H 'Content-Type: text/plain' \
  --data-binary @- \
  https://localhost:8443/stream/echo
```

### Aggregate streamed request body

```bash
printf 'alpha\nbeta\ngamma\n' | \
curl -k --http1.1 \
  -H 'Content-Type: text/plain' \
  --data-binary @- \
  https://localhost:8443/stream/aggregate
```

## Run tests

```bash
mvn test
```

## How to verify gateway streaming vs buffering

This app is useful because both the upstream server and the client output are intentionally time-based:

1. Call the app directly and note the timing. `/stream/text` and `/stream/ndjson` should emit the first item after about 1 second, then continue once per second.
2. Send the same request through your gateway.
3. Compare when the first byte arrives and whether each item continues to arrive incrementally.

The gateway is streaming when:

- the first SSE or NDJSON item appears roughly once per second through the gateway, not all at once at the end
- `/stream/echo` returns each transformed chunk shortly after each input chunk is sent

The gateway is buffering when:

- multiple SSE or NDJSON items arrive together after a delay
- `/stream/echo` does not produce output until the request body is mostly or fully sent
- logs in this app show outbound chunks every second, but the downstream client sees them only after a larger pause

The most useful checks are:

- compare direct-to-app versus through-gateway timings
- test both `GET` response streaming and `POST` bidirectional streaming
- review your gateway settings such as request and response buffering
- watch this app's logs to confirm whether the upstream emitted chunks before the client received them
