package com.dsy1107.ms_crud.venta;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;

    public OutboxPublisher(JdbcTemplate jdbc, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay = 1000)
    @Transactional
    public void publicar() {
        List<Map<String, Object>> filas = jdbc.queryForList("""
            SELECT id, topic, event_key, payload::text AS payload
            FROM outbox_events
            WHERE published_at IS NULL
            ORDER BY created_at
            LIMIT 50
            FOR UPDATE SKIP LOCKED""");

        for (Map<String, Object> f : filas) {
            try {
                kafka.send((String) f.get("topic"),
                           (String) f.get("event_key"),
                           (String) f.get("payload"))
                     .get(10, TimeUnit.SECONDS);
                jdbc.update("UPDATE outbox_events SET published_at = now() WHERE id = ?", f.get("id"));
            } catch (Exception e) {
                log.warn("No se pudo publicar el evento {}; se reintenta", f.get("id"), e);
                break; // conserva el orden: reintenta desde este evento en el próximo ciclo
            }
        }
    }
}
