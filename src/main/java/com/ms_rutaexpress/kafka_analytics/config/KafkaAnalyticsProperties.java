package com.ms_rutaexpress.kafka_analytics.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties(prefix = "app.kafka")
public record KafkaAnalyticsProperties(
        @Valid @NotNull Topics topics,
        @NotBlank String consumerGroup,
        @NotBlank String auditConsumerGroup,
        @NotNull Duration publishTimeout,
        @NotNull Duration retryInterval,
        @Min(0) long retryMaxAttempts,
        @Min(1) int recentEventsLimit
) {
    @ConstructorBinding
    public KafkaAnalyticsProperties {
    }

    public KafkaAnalyticsProperties(
            Topics topics,
            String consumerGroup,
            Duration publishTimeout,
            Duration retryInterval,
            long retryMaxAttempts,
            int recentEventsLimit
    ) {
        this(
                topics,
                consumerGroup,
                "rutaexpress-audit-timeline-v1",
                publishTimeout,
                retryInterval,
                retryMaxAttempts,
                recentEventsLimit
        );
    }

    public record Topics(
            @NotBlank String shipments,
            @NotBlank String analytics,
            @NotBlank String auditTimeline,
            @NotBlank String deadLetterSuffix
    ) {
        @ConstructorBinding
        public Topics {
        }

        public Topics(String shipments, String analytics, String deadLetterSuffix) {
            this(shipments, analytics, "rutaexpress.audit.timeline.v1", deadLetterSuffix);
        }
    }
}