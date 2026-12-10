package com.ms_rutaexpress.kafka_analytics.repository;

import com.ms_rutaexpress.kafka_analytics.entity.AuditTimelineRecord;
import org.springframework.data.domain.Limit;
import org.springframework.data.repository.Repository;

import java.util.List;

public interface AuditTimelineRecordRepository extends Repository<AuditTimelineRecord, String> {

    boolean existsById(String eventId);

    AuditTimelineRecord saveAndFlush(AuditTimelineRecord record);

    List<AuditTimelineRecord> findAllByOrderByOccurredAtDescRecordedAtDesc(Limit limit);
}