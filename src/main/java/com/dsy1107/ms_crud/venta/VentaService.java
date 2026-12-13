package com.dsy1107.ms_crud.venta;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.json.JsonMapper;

@Service
public class VentaService {

    private final JdbcTemplate jdbc;
    private final JsonMapper json;
    private final String ventasRawTopic;

    public VentaService(JdbcTemplate jdbc, JsonMapper json,
            @Value("${app.kafka.topic-ventas-raw}") String ventasRawTopic) {
        this.jdbc = jdbc;
        this.json = json;
        this.ventasRawTopic = ventasRawTopic;
    }

    @Transactional
    public Map<String, Object> crear(String customerId, VentaRequest req) {
        UUID saleId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        Instant now = Instant.now();

        jdbc.update("""
            INSERT INTO sales (id, event_id, store_id, customer_id, status, event_time)
            VALUES (?, ?, ?, ?, 'PENDING', ?)""",
            saleId, eventId, req.storeId(), customerId,
            OffsetDateTime.ofInstant(now, ZoneOffset.UTC));

        List<Map<String, Object>> items = new ArrayList<>();
        for (VentaRequest.Item it : req.items()) {
            BigDecimal price;
            try {
                price = jdbc.queryForObject(
                    "SELECT price FROM products WHERE sku = ? AND active", BigDecimal.class, it.sku());
            } catch (EmptyResultDataAccessException e) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "SKU inexistente: " + it.sku());
            }
            jdbc.update("INSERT INTO sale_items (sale_id, sku, quantity, unit_price) VALUES (?, ?, ?, ?)",
                    saleId, it.sku(), it.quantity(), price);
            items.add(Map.of("sku", it.sku(), "quantity", it.quantity(), "unitPrice", price));
        }

        Map<String, Object> evento = new LinkedHashMap<>();
        evento.put("schemaVersion", 1);
        evento.put("eventId", eventId.toString());
        evento.put("correlationId", saleId.toString());
        evento.put("eventTime", now.toString());
        evento.put("storeId", req.storeId());
        evento.put("customerId", customerId);
        evento.put("items", items);

        jdbc.update("""
            INSERT INTO outbox_events (id, aggregate_id, topic, event_key, payload)
            VALUES (?, ?, ?, ?, ?::jsonb)""",
            UUID.randomUUID(), saleId, ventasRawTopic, req.storeId(), json.writeValueAsString(evento));

        return Map.of("id", saleId, "eventId", eventId, "status", "PENDING");
    }

    public Map<String, Object> obtener(UUID id) {
        try {
            return jdbc.queryForMap(
                "SELECT id, status, total, reject_reason, processed_at FROM sales WHERE id = ?", id);
        } catch (EmptyResultDataAccessException e) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }

    /**
     * Listado para el panel, ordenado por la ultima actualizacion.
     * Por defecto trae las ventas ya PROCESSED (las que cerraron el circuito).
     */
    public List<Map<String, Object>> listar(String status, int limit) {
        String estado = estadoValido(status);
        int tope = Math.min(Math.max(limit, 1), 200);

        return jdbc.query("""
            SELECT id, store_id, customer_id, status, total, reject_reason,
                   event_time, processed_at, updated_at
              FROM sales
             WHERE status = ?
             ORDER BY processed_at DESC NULLS LAST, updated_at DESC
             LIMIT ?""",
            (rs, fila) -> {
                Map<String, Object> v = new LinkedHashMap<>();
                v.put("id", rs.getObject("id", UUID.class));
                v.put("storeId", rs.getString("store_id"));
                v.put("customerId", rs.getString("customer_id"));
                v.put("status", rs.getString("status"));
                v.put("total", rs.getBigDecimal("total"));
                v.put("rejectReason", rs.getString("reject_reason"));
                v.put("eventTime", rs.getObject("event_time", OffsetDateTime.class));
                v.put("processedAt", rs.getObject("processed_at", OffsetDateTime.class));
                v.put("updatedAt", rs.getObject("updated_at", OffsetDateTime.class));
                return v;
            },
            estado, tope);
    }

    private static String estadoValido(String status) {
        String estado = (status == null || status.isBlank()) ? "PROCESSED" : status.trim().toUpperCase();
        if (!estado.equals("PENDING") && !estado.equals("PROCESSED") && !estado.equals("REJECTED")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "status invalido: use PENDING, PROCESSED o REJECTED");
        }
        return estado;
    }
}
