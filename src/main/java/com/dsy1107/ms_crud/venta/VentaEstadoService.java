package com.dsy1107.ms_crud.venta;

import java.math.BigDecimal;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Lleva una venta a su estado final a partir de los resultados del procesador 2.
 *
 * Las transiciones son idempotentes por diseño: solo se aplican desde PENDING.
 * Si el mismo evento se reentrega (rebalanceo, reintento, replay), el UPDATE
 * afecta 0 filas y no altera nada. Eso tambien resuelve la carrera entre un
 * PROCESSED y un REJECTED repetidos: el primero que llega define el estado.
 */
@Service
public class VentaEstadoService {

    private static final Logger log = LoggerFactory.getLogger(VentaEstadoService.class);
    private static final int MAX_MOTIVO = 500;

    private final JdbcTemplate jdbc;

    public VentaEstadoService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public void marcarProcesada(String correlationId, BigDecimal total) {
        UUID id = leerUuid(correlationId);
        if (id == null) {
            return;
        }
        int filas = jdbc.update("""
            UPDATE sales
               SET status = 'PROCESSED', total = ?, reject_reason = NULL,
                   processed_at = now(), updated_at = now()
             WHERE id = ? AND status = 'PENDING'""",
                total, id);

        if (filas == 0) {
            log.info("PROCESADA sin cambios correlationId={} (ya estaba en estado final o no existe)", correlationId);
        } else {
            log.info("PROCESADA correlationId={} total={}", correlationId, total);
        }
    }

    @Transactional
    public void marcarRechazada(String correlationId, String motivo) {
        UUID id = leerUuid(correlationId);
        if (id == null) {
            return;
        }
        String razon = (motivo == null || motivo.isBlank()) ? "SIN_MOTIVO" : recortar(motivo);
        int filas = jdbc.update("""
            UPDATE sales
               SET status = 'REJECTED', reject_reason = ?, updated_at = now()
             WHERE id = ? AND status = 'PENDING'""",
                razon, id);

        if (filas == 0) {
            log.info("RECHAZADA sin cambios correlationId={} (ya estaba en estado final o no existe)", correlationId);
        } else {
            log.info("RECHAZADA correlationId={} motivo={}", correlationId, razon);
        }
    }

    private UUID leerUuid(String correlationId) {
        if (correlationId == null || correlationId.isBlank()) {
            log.error("Resultado sin correlationId; no se puede actualizar la venta");
            return null;
        }
        try {
            return UUID.fromString(correlationId);
        } catch (IllegalArgumentException e) {
            log.error("correlationId no es un UUID valido: {}", correlationId);
            return null;
        }
    }

    private static String recortar(String motivo) {
        return motivo.length() <= MAX_MOTIVO ? motivo : motivo.substring(0, MAX_MOTIVO);
    }
}
