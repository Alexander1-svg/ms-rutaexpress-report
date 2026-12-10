package com.ms_rutaexpress.kafka_analytics.consumer;

import com.ms_rutaexpress.kafka_analytics.entity.AuditTimelineRecord;
import com.ms_rutaexpress.kafka_analytics.event.ShipmentEventV1;
import com.ms_rutaexpress.kafka_analytics.exception.InvalidShipmentEventException;
import com.ms_rutaexpress.kafka_analytics.repository.AuditTimelineRecordRepository;
import com.ms_rutaexpress.kafka_analytics.service.ShipmentEventValidator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Component
public class AuditTimelineConsumer {

    private static final Logger log = LoggerFactory.getLogger(AuditTimelineConsumer.class);

    private final ObjectMapper objectMapper;
    private final ShipmentEventValidator validator;
    private final AuditTimelineRecordRepository timelineRepository;

    public AuditTimelineConsumer(
            ObjectMapper objectMapper,
            ShipmentEventValidator validator,
            AuditTimelineRecordRepository timelineRepository
    ) {
        this.objectMapper = objectMapper;
        this.validator = validator;
        this.timelineRepository = timelineRepository;
    }

    @KafkaListener(
            topics = "${app.kafka.topics.audit-timeline:rutaexpress.audit.timeline.v1}",
            groupId = "${app.kafka.audit-consumer-group:rutaexpress-audit-timeline-v1}"
    )
    public void consume(ConsumerRecord<String, String> record) {
        ShipmentEventV1 event = deserialize(record.value());
        validator.validate(event);

        if (timelineRepository.existsById(event.eventId())) {
            log.info("Evento duplicado descartado en audit-timeline: eventId={}", event.eventId());
            return;
        }

        try {
            timelineRepository.saveAndFlush(AuditTimelineRecord.from(event));
            log.info(
                    "Evento de línea de tiempo de auditoría registrado: eventId={}, shipmentId={}, trackingNumber={}, status={}, partition={}, offset={}",
                    event.eventId(),
                    event.shipmentId(),
                    event.trackingNumber(),
                    event.status(),
                    record.partition(),
                    record.offset()
            );
        } catch (DataIntegrityViolationException duplicate) {
            log.info("Evento concurrente duplicado en audit-timeline: eventId={}", event.eventId());
        }
    }

    private ShipmentEventV1 deserialize(String payload) {
        if (payload == null || payload.isBlank()) {
            throw new InvalidShipmentEventException("Payload Kafka vacío en audit-timeline");
        }
        try {
            return objectMapper.readValue(payload, ShipmentEventV1.class);
        } catch (JacksonException exception) {
            throw new InvalidShipmentEventException("JSON de evento inválido en audit-timeline", exception);
        }
    }
}