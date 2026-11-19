package ru.datacollector.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record SubscriptionResponse(
        Long id,
        String classCode,
        String channel,
        String ticker,
        String status,
        String errorMessage,
        Instant createdAt,
        Instant updatedAt
) {}
