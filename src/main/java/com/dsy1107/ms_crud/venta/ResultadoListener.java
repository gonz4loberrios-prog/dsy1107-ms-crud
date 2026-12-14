package com.dsy1107.ms_crud.venta;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import tools.jackson.databind.json.JsonMapper;

@Component
public class ResultadoListener {

    private static final Logger log = LoggerFactory.getLogger(ResultadoListener.class);

    private final JdbcTemplate jdbc;
    private final JsonMapper json;

    public ResultadoListener(JdbcTemplate jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    @KafkaListener(topics = "${app.kafka.topic-ventas-procesadas}")
    public void procesada(String payload) {
        Map<String, Object> m = leer(payload);
        if (m == null) {
            return;
        }
        UUID id = uuid(m.get("correlationId"));
        if (id == null) {
            log.warn("ventas-procesadas sin correlationId válido; se ignora");
            return;
        }
        BigDecimal total = new BigDecimal(String.valueOf(m.get("total")));
        OffsetDateTime procesadoEn = fecha(m.get("processedAt"));

        int filas = jdbc.update("""
            UPDATE sales
            SET status = 'PROCESSED', total = ?, processed_at = ?, updated_at = now()
            WHERE id = ? AND status = 'PENDING'""", total, procesadoEn, id);

        if (filas == 1) {
            log.info("Venta {} -> PROCESSED total={}", id, total);
        } else {
            log.warn("Venta {} no estaba PENDING (repetida, ya terminal o inexistente); sin cambios", id);
        }
    }

    @KafkaListener(topics = "${app.kafka.topic-ventas-rechazadas}")
    public void rechazada(String payload) {
        Map<String, Object> m = leer(payload);
        if (m == null) {
            return;
        }
        UUID id = uuid(m.get("correlationId"));
        if (id == null) {
            log.warn("ventas-rechazadas sin correlationId válido; se ignora");
            return;
        }
        String motivo = String.valueOf(m.get("reason"));

        int filas = jdbc.update("""
            UPDATE sales
            SET status = 'REJECTED', reject_reason = ?, updated_at = now()
            WHERE id = ? AND status = 'PENDING'""", motivo, id);

        if (filas == 1) {
            log.info("Venta {} -> REJECTED motivo={}", id, motivo);
        } else {
            log.warn("Venta {} no estaba PENDING (repetida, ya terminal o inexistente); sin cambios", id);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> leer(String payload) {
        try {
            return json.readValue(payload, Map.class);
        } catch (Exception e) {
            log.error("Mensaje ilegible; se descarta", e);   // dato malo: no se reintenta
            return null;
        }
    }

    private static UUID uuid(Object o) {
        try {
            return UUID.fromString(String.valueOf(o));
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static OffsetDateTime fecha(Object o) {
        try {
            return OffsetDateTime.ofInstant(Instant.parse(String.valueOf(o)), ZoneOffset.UTC);
        } catch (Exception e) {
            return OffsetDateTime.now(ZoneOffset.UTC);
        }
    }
}
