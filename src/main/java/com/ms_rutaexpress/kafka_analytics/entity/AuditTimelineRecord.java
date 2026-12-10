package com.ms_rutaexpress.kafka_analytics.entity;

import com.ms_rutaexpress.kafka_analytics.event.ShipmentEventV1;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import org.springframework.data.domain.Persistable;

import java.time.Instant;

/**
 * Registro cronológico de auditoría consumido desde rutaexpress.audit.timeline.v1.
 */
@Entity
@Table(name = "AUDIT_TIMELINE_EVENTS", indexes = {
        @Index(name = "IX_AUDIT_TL_OCCURRED", columnList = "OCCURRED_AT"),
        @Index(name = "IX_AUDIT_TL_SHIPMENT", columnList = "SHIPMENT_ID")
})
public class AuditTimelineRecord implements Persistable<String> {

    @Id
    @Column(name = "EVENT_ID", length = 100, nullable = false, updatable = false)
    private String eventId;

    @Column(name = "EVENT_TYPE", length = 60, nullable = false)
    private String eventType;

    @Column(name = "SHIPMENT_ID", length = 100, nullable = false)
    private String shipmentId;

    @Column(name = "CLIENTE_ID", length = 100)
    private String clienteId;

    @Column(name = "TRACKING_NUMBER", length = 100)
    private String trackingNumber;

    @Column(name = "STATUS", length = 60, nullable = false)
    private String status;

    @Column(name = "OCCURRED_AT", nullable = false)
    private Instant occurredAt;

    @Column(name = "RECORDED_AT", nullable = false)
    private Instant recordedAt;

    @Transient
    private boolean newRecord = true;

    protected AuditTimelineRecord() {
    }

    public static AuditTimelineRecord from(ShipmentEventV1 event) {
        AuditTimelineRecord record = new AuditTimelineRecord();
        record.eventId = event.eventId();
        record.eventType = event.eventType() != null ? event.eventType() : "SHIPMENT_STATUS_CHANGED";
        record.shipmentId = event.shipmentId();
        record.clienteId = event.clienteId();
        record.trackingNumber = event.trackingNumber();
        record.status = event.status();
        record.occurredAt = event.occurredAt() != null ? event.occurredAt() : Instant.now();
        record.recordedAt = Instant.now();
        return record;
    }

    @Override
    public String getId() {
        return eventId;
    }

    @Override
    public boolean isNew() {
        return newRecord;
    }

    @PostLoad
    @PostPersist
    void markNotNew() {
        this.newRecord = false;
    }

    public String getEventId() {
        return eventId;
    }

    public String getEventType() {
        return eventType;
    }

    public String getShipmentId() {
        return shipmentId;
    }

    public String getClienteId() {
        return clienteId;
    }

    public String getTrackingNumber() {
        return trackingNumber;
    }

    public String getStatus() {
        return status;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public Instant getRecordedAt() {
        return recordedAt;
    }
}