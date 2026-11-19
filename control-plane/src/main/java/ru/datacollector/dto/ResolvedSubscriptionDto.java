package ru.datacollector.dto;

public record ResolvedSubscriptionDto(
        String classCode,
        String ticker,
        String instrumentUid,
        String channel
) {}
