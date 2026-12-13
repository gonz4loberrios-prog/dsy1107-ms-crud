package com.dsy1107.ms_crud.venta;

import java.math.BigDecimal;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import tools.jackson.databind.json.JsonMapper;

/**
 * Cierra el ciclo: escucha los resultados del procesador 2 y del validador
 * para mover la venta de PENDING a PROCESSED o REJECTED.
 *
 * - ventas-procesadas (procesador 2, clave correlationId): trae el total calculado.
 * - ventas-rechazadas (validador, clave correlationId): trae el motivo del rechazo.
 *
 * Un JSON ilegible se registra y se omite para no bloquear la particion; los
 * errores de base de datos se propagan y el contenedor reintenta (ver KafkaConfig).
 */
@Component
public class ResultadoVentaListener {

    private static final Logger log = LoggerFactory.getLogger(ResultadoVentaListener.class);

    private final VentaEstadoService estados;
    private final JsonMapper json;

    public ResultadoVentaListener(VentaEstadoService estados, JsonMapper json) {
        this.estados = estados;
        this.json = json;
    }

    @KafkaListener(topics = "${app.kafka.topic-ventas-procesadas}")
    public void procesada(ConsumerRecord<String, String> record) {
        Map<String, Object> evento = leer(record);
        if (evento == null) {
            return;
        }
        String correlationId = texto(evento, "correlationId");
        BigDecimal total = numero(evento, "total");
        if (correlationId == null || total == null) {
            log.error("Evento PROCESSED incompleto en {} particion={} offset={}",
                    record.topic(), record.partition(), record.offset());
            return;
        }
        estados.marcarProcesada(correlationId, total);
    }

    @KafkaListener(topics = "${app.kafka.topic-ventas-rechazadas}")
    public void rechazada(ConsumerRecord<String, String> record) {
        Map<String, Object> evento = leer(record);
        if (evento == null) {
            return;
        }
        String correlationId = texto(evento, "correlationId");
        if (correlationId == null) {
            log.error("Evento REJECTED sin correlationId en {} particion={} offset={}",
                    record.topic(), record.partition(), record.offset());
            return;
        }
        estados.marcarRechazada(correlationId, texto(evento, "reason"));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> leer(ConsumerRecord<String, String> record) {
        if (record.value() == null) {
            log.error("Mensaje vacio en {} particion={} offset={}",
                    record.topic(), record.partition(), record.offset());
            return null;
        }
        try {
            return json.readValue(record.value(), Map.class);
        } catch (Exception e) {
            log.error("Mensaje ilegible en {} particion={} offset={}: se omite",
                    record.topic(), record.partition(), record.offset(), e);
            return null;
        }
    }

    private static String texto(Map<String, Object> evento, String campo) {
        Object v = evento.get(campo);
        return (v == null) ? null : String.valueOf(v);
    }

    private static BigDecimal numero(Map<String, Object> evento, String campo) {
        Object v = evento.get(campo);
        if (v instanceof Number n) {
            return new BigDecimal(n.toString());
        }
        if (v instanceof String s) {
            try {
                return new BigDecimal(s);
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }
}
