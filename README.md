# dsy1107-ms-crud

Microservicio de escritura y consulta de ventas. Persiste en PostgreSQL, publica el evento
`ventas-raw` mediante **outbox** y cierra el ciclo cuando llegan los resultados del pipeline.

## Responsabilidades

- Crear una venta (`PENDING`) con su outbox en la misma transacción.
- Publicar el evento pendiente del outbox hacia `ventas-raw`.
- Consumir los resultados y llevar la venta a su estado final:
  - `ventas-procesadas` → `PROCESSED` + `total`
  - `ventas-rechazadas` → `REJECTED` + `reject_reason`
- Exponer el panel de ventas procesadas.

```
POST /ventas ──► sales (PENDING) + outbox ──► ventas-raw
                                                │
                                   ms-validacion│ ──► ventas-rechazadas ──┐
                                                ▼                         │
                                        ventas-validadas                 │
                                                │                         │
                                    ms-negocio  ▼                         │
                                        ventas-procesadas ────────────────┤
                                                                          ▼
                                                   ms-crud: PENDING ──► PROCESSED / REJECTED
```

## Endpoints

| Método | Ruta | Descripción |
|---|---|---|
| `POST` | `/ventas` | Crea la venta (`202 Accepted`). Cabecera opcional `X-Customer-Id`. |
| `GET` | `/ventas/{id}` | Estado actual: `id`, `status`, `total`, `reject_reason`. |
| `GET` | `/ventas?status=PROCESSED&limit=50` | Panel. `status`: `PENDING`, `PROCESSED` o `REJECTED` (por defecto `PROCESSED`); `limit` se acota a 1..200. Ordena por `processed_at DESC`. |

```powershell
$body = '{"storeId":"Tienda-01","items":[{"sku":"SKU-100","quantity":2}]}'
Invoke-RestMethod -Method Post -Uri http://localhost:8081/ventas `
  -ContentType application/json -Headers @{"X-Customer-Id"="cliente-1"} -Body $body
```

## Idempotencia del consumidor

El estado final se aplica con un `UPDATE` condicionado:

```sql
UPDATE sales SET status = 'PROCESSED', total = ?, updated_at = now()
 WHERE id = ? AND status = 'PENDING';
```

- Si la venta ya está en estado final, el `UPDATE` afecta 0 filas: el duplicado se ignora.
- Reentregas y replays son inofensivos; el primer resultado define el estado.
- Los errores de base de datos se reintentan indefinidamente (`FixedBackOff`).
- Un JSON ilegible o un `correlationId` inválido se registra y se omite para no bloquear la partición.
- Detalle y alternativas en `dsy1107-infra/docs/adr/0002-consumidores-resultado-en-ms-crud.md`.

## Outbox

`VentaService.crear` inserta la venta y el evento en `outbox_events` dentro de una transacción.
`OutboxPublisher` toma los pendientes con `FOR UPDATE SKIP LOCKED`, publica con `acks=all` e
idempotencia del productor, y marca `published_at`. Si el envío falla, corta el ciclo para conservar
el orden y reintenta en el siguiente barrido.

## Configuración

| Variable | Default | Uso |
|---|---|---|
| DB_URL | jdbc:postgresql://localhost:5432/ventas | Conexión |
| DB_USERNAME | entas | Usuario |
| DB_PASSWORD | **sin default** | Debe coincidir con POSTGRES_PASSWORD de dsy1107-infra |
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092,localhost:9093 | Brokers |
| KAFKA_TOPIC_VENTAS_RAW | entas-raw | Topic de salida |
| KAFKA_TOPIC_VENTAS_PROCESADAS | entas-procesadas | Resultado del procesador 2 |
| KAFKA_TOPIC_VENTAS_RECHAZADAS | entas-rechazadas | Rechazos del validador |
| SERVER_PORT | 8081 | Puerto HTTP |

El consumidor usa group-id: ms-crud, uto-offset-reset: earliest, enable-auto-commit: false y
listener.ack-mode: record: el offset de cada registro se confirma cuando el UPDATE termina.
## Ejecución

Requisitos: JDK 21, Docker con `dsy1107-infra` arriba y topics creados.

```powershell
$env:DB_PASSWORD="cambiar-en-local"
.\mvnw.cmd spring-boot:run
```

## Pruebas

```powershell
$env:DB_PASSWORD="cambiar-en-local"
.\mvnw.cmd test
```

- `VentaEstadoServiceTest`: transición condicionada, motivo por defecto y `correlationId` inválido.
- `ResultadoVentaListenerTest`: mapeo de `total`/`reason`, JSON ilegible y evento incompleto.
- `MsCrudApplicationTests`: carga de contexto (requiere PostgreSQL arriba).
