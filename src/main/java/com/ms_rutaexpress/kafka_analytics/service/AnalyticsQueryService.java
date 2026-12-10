package com.ms_rutaexpress.kafka_analytics.service;

import com.ms_rutaexpress.kafka_analytics.dto.AnalyticsSummaryResponse;
import com.ms_rutaexpress.kafka_analytics.dto.RecentShipmentEventResponse;
import com.ms_rutaexpress.kafka_analytics.dto.StatusAnalyticsResponse;
import com.ms_rutaexpress.kafka_analytics.repository.AnalyticsStore;
import com.ms_rutaexpress.kafka_analytics.repository.AuditTimelineRecordRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.Limit;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class AnalyticsQueryService {

    private final AnalyticsStore store;
    private final AuditTimelineRecordRepository auditTimelineRepository;

    @Autowired
    public AnalyticsQueryService(
            AnalyticsStore store,
            AuditTimelineRecordRepository auditTimelineRepository
    ) {
        this.store = store;
        this.auditTimelineRepository = auditTimelineRepository;
    }

    public AnalyticsQueryService(AnalyticsStore store) {
        this(store, null);
    }

    public AnalyticsSummaryResponse summary() {
        return store.snapshot();
    }

    public StatusAnalyticsResponse statuses() {
        return new StatusAnalyticsResponse(store.byStatus());
    }

    public List<RecentShipmentEventResponse> recent(int limit) {
        if (auditTimelineRepository != null) {
            List<RecentShipmentEventResponse> timeline = auditTimelineRepository
                    .findAllByOrderByOccurredAtDescRecordedAtDesc(Limit.of(limit))
                    .stream()
                    .map(record -> new RecentShipmentEventResponse(
                            record.getEventId(),
                            record.getShipmentId(),
                            record.getClienteId(),
                            record.getTrackingNumber(),
                            record.getStatus(),
                            record.getOccurredAt(),
                            record.getRecordedAt()
                    ))
                    .toList();

            if (!timeline.isEmpty()) {
                return timeline;
            }
        }
        return store.recent(limit);
    }
}