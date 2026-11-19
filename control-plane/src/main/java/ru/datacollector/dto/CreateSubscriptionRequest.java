package ru.datacollector.dto;

import jakarta.validation.constraints.NotBlank;

public record CreateSubscriptionRequest(
        @NotBlank(message = "Режим торгов (classCode) не должен быть пустым")
        String classCode,
        @NotBlank(message = "Тикер инструмента не должен быть пустым")
        String ticker,
        @NotBlank(message = "Значение типа собираемых данных не должно быть пустым")
        String channel
) {}
