package ru.datacollector.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import ru.datacollector.dto.CreateSubscriptionRequest;
import ru.datacollector.dto.ResolvedSubscriptionDto;
import ru.datacollector.dto.SubscriptionResponse;
import ru.datacollector.exception.IllegalSubscriptionStateException;
import ru.datacollector.exception.SymbolNotFoundException;
import ru.datacollector.mapper.SubscriptionMapper;
import ru.datacollector.model.Status;
import ru.datacollector.repository.entity.InstrumentEntity;
import ru.datacollector.repository.entity.SubscriptionEntity;
import ru.datacollector.streaming.DataCollectorMarketDataStreamManager;
import ru.tinkoff.piapi.contract.v1.SubscribeTradesResponse;
import ru.tinkoff.piapi.contract.v1.Trade;
import ru.tinkoff.piapi.contract.v1.TradeSourceType;
import ru.tinkoff.piapi.contract.v1.TradeSubscription;
import ru.ttech.piapi.core.connector.streaming.listeners.OnNextListener;
import ru.ttech.piapi.core.impl.marketdata.subscription.Instrument;
import ru.ttech.piapi.core.impl.marketdata.subscription.SubscriptionResultMapper;
import ru.ttech.piapi.core.impl.marketdata.subscription.SubscriptionStatus;
import ru.ttech.piapi.core.impl.marketdata.wrapper.OpenInterestWrapper;
import ru.ttech.piapi.core.impl.marketdata.wrapper.TradeWrapper;

import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SubscriptionServiceTest {

    private static final Long TEST_ID = 1L;
    private static final Long TEST_ID_2 = 2L;
    private static final String CLASS_CODE = "TQBR";
    private static final String CHANNEL = "trades";
    private static final String TICKER = "SBER";
    private static final String INSTRUMENT_UID = "uid-sber-1";
    private static final String TICKER_2 = "GAZP";
    private static final String INSTRUMENT_UID_2 = "uid-gazp-2";
    private static final Instrument INSTRUMENT = new Instrument(INSTRUMENT_UID);
    private static final Instrument INSTRUMENT_2 = new Instrument(INSTRUMENT_UID_2);
    private static final Instant TEST_TIMESTAMP = Instant.parse("2026-01-01T10:00:00Z");
    private static final String ERROR_MESSAGE = "Network timeout";
    private static final String REJECTED_BY_EXCHANGE = "Subscription rejected by exchange";
    private static final String RAW_TOPIC = "market.raw";

    @Mock
    private KafkaDataProducerService kafkaProducer;

    @Mock
    private SubscriptionStorageService storageService;

    @Mock
    private SubscriptionMapper mapper;

    @Mock
    private DataCollectorMarketDataStreamManager marketDataStreamManager;

    @Mock
    private TinvestService tinvestService;

    @InjectMocks
    private SubscriptionService subscriptionService;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(subscriptionService, "rawTopic", RAW_TOPIC);
        lenient().when(tinvestService.resolve(any(), any())).thenAnswer(invocation -> {
            String classCode = invocation.getArgument(0);
            String ticker = invocation.getArgument(1);
            String uid = TICKER_2.equalsIgnoreCase(ticker) ? INSTRUMENT_UID_2 : INSTRUMENT_UID;
            return new InstrumentEntity(
                    uid,
                    ticker.toUpperCase(Locale.ROOT),
                    classCode.toUpperCase(Locale.ROOT),
                    "share",
                    "Test",
                    1,
                    "RUB",
                    true,
                    TEST_TIMESTAMP
            );
        });
    }

    private SubscriptionEntity createEntity(Status status, int refCount) {
        return new SubscriptionEntity(
                TEST_ID,
                CLASS_CODE,
                CHANNEL,
                TICKER,
                INSTRUMENT_UID,
                status,
                null,
                TEST_TIMESTAMP,
                TEST_TIMESTAMP,
                refCount
        );
    }

    private SubscriptionResponse createResponse(Status status) {
        return new SubscriptionResponse(
                TEST_ID,
                CLASS_CODE,
                CHANNEL,
                TICKER,
                status.name(),
                null,
                TEST_TIMESTAMP,
                TEST_TIMESTAMP
        );
    }

    // =========================================================================
    // Группа 1: Создание подписки (subscribe)
    // =========================================================================

    @Test
    @DisplayName("1. subscribe: для первого клиента (refCount = 1) запускает сетевой стрим к бирже")
    void subscribe_whenFirstClient_startsStreamSubscription() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity entity = createEntity(Status.CONNECTING, 1);
        SubscriptionResponse expectedResponse = createResponse(Status.CONNECTING);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(expectedResponse);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(new CompletableFuture<>());

        SubscriptionResponse actual = subscriptionService.subscribe(request);

        assertThat(actual).isEqualTo(expectedResponse);
        verify(storageService).getOrCreate(resolvedDto);
        verify(mapper).toDto(entity);
        verify(marketDataStreamManager).subscribeTradeAsync(
                eq(INSTRUMENT),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                any(),
                any()
        );
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("1b. subscribe: предзаполняет partitionKeyCache при непустом тикере")
    @SuppressWarnings("unchecked")
    void subscribe_prepopulatesPartitionKeyCacheOnlyWhenTickerIsNotBlank() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity entity = createEntity(Status.CONNECTING, 1);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(createResponse(Status.CONNECTING));
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(new CompletableFuture<>());

        subscriptionService.subscribe(request);

        ArgumentCaptor<ru.ttech.piapi.core.connector.streaming.listeners.OnNextListener<ru.ttech.piapi.core.impl.marketdata.wrapper.TradeWrapper>> listenerCaptor =
                ArgumentCaptor.forClass(ru.ttech.piapi.core.connector.streaming.listeners.OnNextListener.class);
        verify(marketDataStreamManager).subscribeTradeAsync(any(), any(), anyBoolean(), listenerCaptor.capture(), any());

        var tradeWithoutTicker = ru.tinkoff.piapi.contract.v1.Trade.newBuilder().setInstrumentUid(INSTRUMENT_UID).build();
        var wrapper = mock(ru.ttech.piapi.core.impl.marketdata.wrapper.TradeWrapper.class);
        when(wrapper.getOriginal()).thenReturn(tradeWithoutTicker);
        listenerCaptor.getValue().onNext(wrapper);

        verify(kafkaProducer).send("market.raw", "TQBR:TRADE:SBER", tradeWithoutTicker.toByteArray());
    }

    @Test
    @DisplayName("1c. recover: предзаполняет partitionKeyCache при непустом тикере")
    @SuppressWarnings("unchecked")
    void recover_prepopulatesPartitionKeyCache() {
        SubscriptionEntity entity = createEntity(Status.ACTIVE, 1);
        when(marketDataStreamManager.isSubscribedTrades(INSTRUMENT)).thenReturn(false);
        when(marketDataStreamManager.subscribeTradesBatchAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(new CompletableFuture<>());

        subscriptionService.recover(List.of(entity));

        ArgumentCaptor<ru.ttech.piapi.core.connector.streaming.listeners.OnNextListener<ru.ttech.piapi.core.impl.marketdata.wrapper.TradeWrapper>> listenerCaptor =
                ArgumentCaptor.forClass(ru.ttech.piapi.core.connector.streaming.listeners.OnNextListener.class);
        verify(marketDataStreamManager).subscribeTradesBatchAsync(any(), any(), anyBoolean(), listenerCaptor.capture(), any());

        var tradeWithoutTicker = ru.tinkoff.piapi.contract.v1.Trade.newBuilder().setInstrumentUid(INSTRUMENT_UID).build();
        var wrapper = mock(ru.ttech.piapi.core.impl.marketdata.wrapper.TradeWrapper.class);
        when(wrapper.getOriginal()).thenReturn(tradeWithoutTicker);
        listenerCaptor.getValue().onNext(wrapper);

        verify(kafkaProducer).send(RAW_TOPIC, "TQBR:TRADE:SBER", tradeWithoutTicker.toByteArray());
    }

    @Test
    @DisplayName("1d. restart: предзаполняет partitionKeyCache при непустом тикере")
    @SuppressWarnings("unchecked")
    void restart_prepopulatesPartitionKeyCache() {
        SubscriptionEntity entity = createEntity(Status.CONNECTING, 1);
        when(storageService.markRestarting(1L)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(createResponse(Status.CONNECTING));
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(new CompletableFuture<>());

        subscriptionService.restart(1L);

        ArgumentCaptor<ru.ttech.piapi.core.connector.streaming.listeners.OnNextListener<ru.ttech.piapi.core.impl.marketdata.wrapper.TradeWrapper>> listenerCaptor =
                ArgumentCaptor.forClass(ru.ttech.piapi.core.connector.streaming.listeners.OnNextListener.class);
        verify(marketDataStreamManager).subscribeTradeAsync(any(), any(), anyBoolean(), listenerCaptor.capture(), any());

        var tradeWithoutTicker = ru.tinkoff.piapi.contract.v1.Trade.newBuilder().setInstrumentUid(INSTRUMENT_UID).build();
        var wrapper = mock(ru.ttech.piapi.core.impl.marketdata.wrapper.TradeWrapper.class);
        when(wrapper.getOriginal()).thenReturn(tradeWithoutTicker);
        listenerCaptor.getValue().onNext(wrapper);

        verify(kafkaProducer).send(RAW_TOPIC, "TQBR:TRADE:SBER", tradeWithoutTicker.toByteArray());
    }

    @Test
    @DisplayName("2. subscribe: для повторного клиента (refCount > 1) не запускает стрим повторно")
    void subscribe_whenSubsequentClient_doesNotStartStreamSubscription() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity entity = createEntity(Status.ACTIVE, 2);
        SubscriptionResponse expectedResponse = createResponse(Status.ACTIVE);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(expectedResponse);

        SubscriptionResponse actual = subscriptionService.subscribe(request);

        assertThat(actual).isEqualTo(expectedResponse);
        verify(storageService).getOrCreate(resolvedDto);
        verify(mapper).toDto(entity);
        verify(marketDataStreamManager, never()).subscribeTradeAsync(any(), any(), anyBoolean(), any(), any());
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("3. subscribe: при успешном подтверждении биржей (OK) переводит подписку в ACTIVE")
    void subscribe_whenStreamSucceeds_marksActiveInStorage() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity entity = createEntity(Status.CONNECTING, 1);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(entity);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(SubscriptionStatus.OK));

        subscriptionService.subscribe(request);

        verify(storageService).getOrCreate(resolvedDto);
        verify(storageService).markActive(TEST_ID);
        verify(storageService, never()).markFailed(any(), any());
        verify(mapper).toDto(entity);
        verify(marketDataStreamManager).subscribeTradeAsync(
                eq(INSTRUMENT),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                any(),
                any()
        );
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("4. subscribe: при отклонении подписки биржей переводит подписку в FAILED")
    void subscribe_whenStreamRejectedByExchange_marksFailedInStorage() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity entity = createEntity(Status.CONNECTING, 1);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(entity);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(SubscriptionStatus.ERROR));

        subscriptionService.subscribe(request);

        verify(storageService).getOrCreate(resolvedDto);
        verify(storageService).markFailed(TEST_ID, REJECTED_BY_EXCHANGE);
        verify(storageService, never()).markActive(any());
        verify(mapper).toDto(entity);
        verify(marketDataStreamManager).subscribeTradeAsync(
                eq(INSTRUMENT),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                any(),
                any()
        );
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("5. subscribe: при сетевом сбое gRPC-стрима переводит подписку в FAILED")
    void subscribe_whenStreamCompletesExceptionally_marksFailedInStorage() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity entity = createEntity(Status.CONNECTING, 1);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(entity);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException(ERROR_MESSAGE)));

        subscriptionService.subscribe(request);

        verify(storageService).getOrCreate(resolvedDto);
        verify(storageService).markFailed(TEST_ID, ERROR_MESSAGE);
        verify(storageService, never()).markActive(any());
        verify(mapper).toDto(entity);
        verify(marketDataStreamManager).subscribeTradeAsync(
                eq(INSTRUMENT),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                any(),
                any()
        );
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    // =========================================================================
    // Группа 2: Отписка (unsubscribe)
    // =========================================================================

    @Test
    @DisplayName("6. unsubscribe: если остаются другие клиенты (refCount > 0), стрим в SDK не закрывается")
    void unsubscribe_whenRemainingRefs_doesNotUnsubscribeFromManager() {
        SubscriptionEntity entity = createEntity(Status.ACTIVE, 1);
        SubscriptionResponse expectedResponse = createResponse(Status.ACTIVE);

        when(storageService.decrementRefCount(TEST_ID)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(expectedResponse);

        SubscriptionResponse actual = subscriptionService.unsubscribe(TEST_ID);

        assertThat(actual).isEqualTo(expectedResponse);
        verify(storageService).decrementRefCount(TEST_ID);
        verify(mapper).toDto(entity);
        verify(marketDataStreamManager, never()).unsubscribeTrades(any(), anyBoolean(), any());
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("7. unsubscribe: при уходе последнего клиента (refCount <= 0) закрывает физический стрим")
    void unsubscribe_whenLastRef_unsubscribesFromManager() {
        SubscriptionEntity entity = createEntity(Status.TERMINATED, 0);
        SubscriptionResponse expectedResponse = createResponse(Status.TERMINATED);

        when(storageService.decrementRefCount(TEST_ID)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(expectedResponse);

        SubscriptionResponse actual = subscriptionService.unsubscribe(TEST_ID);

        assertThat(actual).isEqualTo(expectedResponse);
        verify(storageService).decrementRefCount(TEST_ID);
        verify(mapper).toDto(entity);
        verify(marketDataStreamManager).unsubscribeTrades(
                Set.of(INSTRUMENT),
                false,
                TradeSourceType.TRADE_SOURCE_ALL
        );
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    // =========================================================================
    // Группа 3: Перезапуск (restart)
    // =========================================================================

    @Test
    @DisplayName("8. restart: для сбойной подписки переводит статус в хранилище и запускает стрим без вызова TinvestService")
    void restart_whenValid_restartsStreamSubscription() {
        SubscriptionEntity entity = createEntity(Status.CONNECTING, 1);
        SubscriptionResponse expectedResponse = createResponse(Status.CONNECTING);

        when(storageService.markRestarting(TEST_ID)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(expectedResponse);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(new CompletableFuture<>());

        SubscriptionResponse actual = subscriptionService.restart(TEST_ID);

        assertThat(actual).isEqualTo(expectedResponse);
        verifyNoInteractions(tinvestService);
        verify(storageService).markRestarting(TEST_ID);
        verify(mapper).toDto(entity);
        verify(marketDataStreamManager).subscribeTradeAsync(
                eq(INSTRUMENT),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                any(),
                any()
        );
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("9. restart: если хранилище запрещает перезапуск (IllegalSubscriptionStateException), стрим не запускается")
    void restart_whenStorageRejects_doesNotStartStream() {
        when(storageService.markRestarting(TEST_ID))
                .thenThrow(new IllegalSubscriptionStateException("Cannot restart ACTIVE subscription"));

        assertThatThrownBy(() -> subscriptionService.restart(TEST_ID))
                .isInstanceOf(IllegalSubscriptionStateException.class)
                .hasMessage("Cannot restart ACTIVE subscription");

        verify(storageService).markRestarting(TEST_ID);
        verify(marketDataStreamManager, never()).subscribeTradeAsync(any(), any(), anyBoolean(), any(), any());
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    // =========================================================================
    // Группа 4: Пакетное восстановление стримов (recover)
    // =========================================================================

    @Test
    @DisplayName("10. recover: при пустом списке подписок не производит сетевых вызовов")
    void recover_whenEmptyList_doesNothing() {
        List<SubscriptionEntity> emptyList = List.of();

        subscriptionService.recover(emptyList);

        verifyNoInteractions(tinvestService);
        verify(marketDataStreamManager, never()).subscribeTradesBatchAsync(any(), any(), anyBoolean(), any(), any());
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("11. recover: отфильтровывает инструменты, которые уже есть в стриме")
    void recover_whenAllAlreadySubscribed_doesNotCallManager() {
        SubscriptionEntity entity = createEntity(Status.ACTIVE, 1);
        when(marketDataStreamManager.isSubscribedTrades(INSTRUMENT)).thenReturn(true);

        subscriptionService.recover(List.of(entity));

        verifyNoInteractions(tinvestService);
        verify(marketDataStreamManager).isSubscribedTrades(INSTRUMENT);
        verify(marketDataStreamManager, never()).subscribeTradesBatchAsync(any(), any(), anyBoolean(), any(), any());
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("12. recover: при успешной батчевой подписке переводит все инструменты в ACTIVE")
    void recover_whenBatchSubscribedSuccessfully_marksAllActive() {
        SubscriptionEntity entity1 = createEntity(Status.CONNECTING, 1);
        SubscriptionEntity entity2 = new SubscriptionEntity(
                TEST_ID_2, CLASS_CODE, CHANNEL, TICKER_2, INSTRUMENT_UID_2,
                Status.CONNECTING, null, TEST_TIMESTAMP, TEST_TIMESTAMP, 1
        );

        when(marketDataStreamManager.isSubscribedTrades(any())).thenReturn(false);

        var realisticResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730N88")
                        .setInstrumentUid(INSTRUMENT_UID)
                        .setTicker(TICKER)
                        .setClassCode(CLASS_CODE)
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730RP0")
                        .setInstrumentUid(INSTRUMENT_UID_2)
                        .setTicker(TICKER_2)
                        .setClassCode(CLASS_CODE)
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        when(marketDataStreamManager.subscribeTradesBatchAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(realisticResult));

        subscriptionService.recover(List.of(entity1, entity2));

        verifyNoInteractions(tinvestService);
        verify(storageService).markActive(TEST_ID);
        verify(storageService).markActive(TEST_ID_2);
        verify(storageService, never()).markFailed(any(), any());
        verifyNoMoreInteractions(storageService, marketDataStreamManager);
    }

    @Test
    @DisplayName("13. recover: при частичном отказе биржи переводит каждый инструмент в соответствующий статус")
    void recover_whenPartialFailureInBatch_marksEachAccurately() {
        SubscriptionEntity entity1 = createEntity(Status.CONNECTING, 1);
        SubscriptionEntity entity2 = new SubscriptionEntity(
                TEST_ID_2, CLASS_CODE, CHANNEL, TICKER_2, INSTRUMENT_UID_2,
                Status.CONNECTING, null, TEST_TIMESTAMP, TEST_TIMESTAMP, 1
        );

        when(marketDataStreamManager.isSubscribedTrades(any())).thenReturn(false);

        var realisticResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730N88")
                        .setInstrumentUid(INSTRUMENT_UID)
                        .setTicker(TICKER)
                        .setClassCode(CLASS_CODE)
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730RP0")
                        .setInstrumentUid(INSTRUMENT_UID_2)
                        .setTicker(TICKER_2)
                        .setClassCode(CLASS_CODE)
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_INSTRUMENT_NOT_FOUND)
                        .build())
                .build());
        when(marketDataStreamManager.subscribeTradesBatchAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(realisticResult));

        subscriptionService.recover(List.of(entity1, entity2));

        verifyNoInteractions(tinvestService);
        verify(storageService).markActive(TEST_ID);
        verify(storageService).markFailed(TEST_ID_2, REJECTED_BY_EXCHANGE);
        verifyNoMoreInteractions(storageService, marketDataStreamManager);
    }

    @Test
    @DisplayName("14. recover: при сетевом сбое всего батча переводит все восстанавливаемые подписки в FAILED")
    void recover_whenBatchStreamFailsExceptionally_marksAllFailed() {
        SubscriptionEntity entity1 = createEntity(Status.CONNECTING, 1);
        SubscriptionEntity entity2 = new SubscriptionEntity(
                TEST_ID_2, CLASS_CODE, CHANNEL, TICKER_2, INSTRUMENT_UID_2,
                Status.CONNECTING, null, TEST_TIMESTAMP, TEST_TIMESTAMP, 1
        );

        when(marketDataStreamManager.isSubscribedTrades(any())).thenReturn(false);
        when(marketDataStreamManager.subscribeTradesBatchAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException(ERROR_MESSAGE)));

        subscriptionService.recover(List.of(entity1, entity2));

        verifyNoInteractions(tinvestService);
        verify(storageService).markFailed(TEST_ID, ERROR_MESSAGE);
        verify(storageService).markFailed(TEST_ID_2, ERROR_MESSAGE);
        verify(storageService, never()).markActive(any());
        verifyNoMoreInteractions(storageService, marketDataStreamManager);
    }

    // =========================================================================
    // Группа 5: Чтение данных (findById и findAll)
    // =========================================================================

    @Test
    @DisplayName("15. findById: делегирует запрос в хранилище и конвертирует сущность в DTO")
    void findById_delegatesToStorageAndMapper() {
        SubscriptionEntity entity = createEntity(Status.ACTIVE, 1);
        SubscriptionResponse expectedResponse = createResponse(Status.ACTIVE);

        when(storageService.findById(TEST_ID)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(expectedResponse);

        SubscriptionResponse actual = subscriptionService.findById(TEST_ID);

        assertThat(actual).isEqualTo(expectedResponse);
        verify(storageService).findById(TEST_ID);
        verify(mapper).toDto(entity);
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("16. findAll: делегирует запрос с фильтрами в хранилище и конвертирует список в DTO")
    void findAll_delegatesToStorageAndMapper() {
        SubscriptionEntity entity = createEntity(Status.ACTIVE, 1);
        SubscriptionResponse expectedResponse = createResponse(Status.ACTIVE);

        when(storageService.findAll(CLASS_CODE, CHANNEL, Status.ACTIVE)).thenReturn(List.of(entity));
        when(mapper.toDto(entity)).thenReturn(expectedResponse);

        List<SubscriptionResponse> actual = subscriptionService.findAll(CLASS_CODE, CHANNEL, Status.ACTIVE);

        assertThat(actual).containsExactly(expectedResponse);
        verify(storageService).findAll(CLASS_CODE, CHANNEL, Status.ACTIVE);
        verify(mapper).toDto(entity);
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    // =========================================================================
    // Группа 6: Граничные случаи (дедупликация и частичная подписка при recover)
    // =========================================================================

    @Test
    @DisplayName("17. recover: дедуплицирует повторяющиеся инструменты перед вызовом менеджера")
    void recover_whenDuplicateInstrumentsInBatch_deduplicatesBeforeCallingManager() {
        SubscriptionEntity entity1 = createEntity(Status.CONNECTING, 1);
        SubscriptionEntity entity1Dup = new SubscriptionEntity(
                999L, CLASS_CODE, CHANNEL, TICKER, INSTRUMENT_UID,
                Status.CONNECTING, null, TEST_TIMESTAMP, TEST_TIMESTAMP, 1
        );

        when(marketDataStreamManager.isSubscribedTrades(INSTRUMENT)).thenReturn(false);
        var realisticResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730N88")
                        .setInstrumentUid(INSTRUMENT_UID)
                        .setTicker(TICKER)
                        .setClassCode(CLASS_CODE)
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        when(marketDataStreamManager.subscribeTradesBatchAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(realisticResult));

        subscriptionService.recover(List.of(entity1, entity1Dup));

        verify(marketDataStreamManager).subscribeTradesBatchAsync(
                eq(Set.of(INSTRUMENT)),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                any(),
                any()
        );
        verify(storageService).markActive(TEST_ID);
        verifyNoMoreInteractions(storageService, marketDataStreamManager);
    }

    @Test
    @DisplayName("18. recover: отправляет в стрим только те инструменты, которые еще не подписаны")
    void recover_whenPartiallySubscribed_onlySubscribesNewInstruments() {
        SubscriptionEntity entity1 = createEntity(Status.ACTIVE, 1);
        SubscriptionEntity entity2 = new SubscriptionEntity(
                TEST_ID_2, CLASS_CODE, CHANNEL, TICKER_2, INSTRUMENT_UID_2,
                Status.CONNECTING, null, TEST_TIMESTAMP, TEST_TIMESTAMP, 1
        );

        when(marketDataStreamManager.isSubscribedTrades(INSTRUMENT)).thenReturn(true);
        when(marketDataStreamManager.isSubscribedTrades(INSTRUMENT_2)).thenReturn(false);

        var realisticResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730RP0")
                        .setInstrumentUid(INSTRUMENT_UID_2)
                        .setTicker(TICKER_2)
                        .setClassCode(CLASS_CODE)
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        when(marketDataStreamManager.subscribeTradesBatchAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(realisticResult));

        subscriptionService.recover(List.of(entity1, entity2));

        verify(marketDataStreamManager).isSubscribedTrades(INSTRUMENT);
        verify(marketDataStreamManager).isSubscribedTrades(INSTRUMENT_2);
        verify(marketDataStreamManager).subscribeTradesBatchAsync(
                eq(Set.of(INSTRUMENT_2)),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                any(),
                any()
        );
        verify(storageService).markActive(TEST_ID_2);
        verifyNoMoreInteractions(storageService, marketDataStreamManager);
    }

    @Test
    @DisplayName("19. subscribe: при завершении фьючера с null-результатом без ошибки переводит подписку в FAILED")
    void subscribe_whenStreamReturnsNullResult_marksFailedInStorage() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity entity = createEntity(Status.CONNECTING, 1);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(entity);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        subscriptionService.subscribe(request);

        verify(storageService).getOrCreate(resolvedDto);
        verify(storageService).markFailed(TEST_ID, REJECTED_BY_EXCHANGE);
        verify(storageService, never()).markActive(any());
        verify(mapper).toDto(entity);
        verifyNoMoreInteractions(storageService, mapper, marketDataStreamManager);
    }

    @Test
    @DisplayName("20. subscribe: зарегистрированные tradeListener и openInterestListener успешно обрабатывают поступающие события")
    void subscribe_listeners_handleIncomingEventsWithoutException() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity entity = createEntity(Status.CONNECTING, 1);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(entity);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(new CompletableFuture<>());

        subscriptionService.subscribe(request);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<OnNextListener<TradeWrapper>> tradeCaptor = ArgumentCaptor.forClass(OnNextListener.class);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<OnNextListener<OpenInterestWrapper>> oiCaptor = ArgumentCaptor.forClass(OnNextListener.class);

        verify(marketDataStreamManager).subscribeTradeAsync(
                eq(INSTRUMENT),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                tradeCaptor.capture(),
                oiCaptor.capture()
        );

        Trade trade = Trade.newBuilder()
                .setInstrumentUid(INSTRUMENT_UID)
                .setClassCode(CLASS_CODE)
                .setTicker(TICKER)
                .build();
        TradeWrapper tradeWrapper = mock(TradeWrapper.class);
        when(tradeWrapper.getOriginal()).thenReturn(trade);

        tradeCaptor.getValue().onNext(tradeWrapper);
        oiCaptor.getValue().onNext(mock(OpenInterestWrapper.class));

        verify(kafkaProducer).send(RAW_TOPIC, "TQBR:TRADE:SBER", trade.toByteArray());
    }

    @Test
    @DisplayName("21. subscribe: после полной отписки (TERMINATED) повторный запрос успешно поднимает подписку в ACTIVE")
    void subscribe_afterUnsubscribe_successfullyReactivatesStream() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity activeEntity = createEntity(Status.ACTIVE, 1);
        SubscriptionEntity terminatedEntity = createEntity(Status.TERMINATED, 0);
        SubscriptionEntity connectingEntity = createEntity(Status.CONNECTING, 1);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(activeEntity);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(SubscriptionStatus.OK));

        subscriptionService.subscribe(request);
        verify(storageService).markActive(TEST_ID);

        when(storageService.decrementRefCount(TEST_ID)).thenReturn(terminatedEntity);
        subscriptionService.unsubscribe(TEST_ID);
        verify(marketDataStreamManager).unsubscribeTrades(Set.of(INSTRUMENT), false, TradeSourceType.TRADE_SOURCE_ALL);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(connectingEntity);
        subscriptionService.subscribe(request);

        verify(storageService, times(2)).markActive(TEST_ID);
        verify(storageService, never()).markFailed(any(), any());
    }

    // =========================================================================
    // Группа 7: Резолв инструментов через TinvestService
    // =========================================================================

    @Test
    @DisplayName("22. subscribe: при создании подписки с тикером SBER резолвит пару (classCode, ticker) и передает ResolvedSubscriptionDto в хранилище")
    void subscribe_whenTickerProvided_resolvesPairAndPassesDtoToStorageAndUidToStream() {
        String uid = "uid-sber-999";
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var expectedStorageDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, uid, CHANNEL);
        var entity = new SubscriptionEntity(
                TEST_ID,
                CLASS_CODE,
                CHANNEL,
                TICKER,
                uid,
                Status.CONNECTING,
                null,
                TEST_TIMESTAMP,
                TEST_TIMESTAMP,
                1
        );
        var expectedResponse = new SubscriptionResponse(
                TEST_ID,
                CLASS_CODE,
                CHANNEL,
                TICKER,
                Status.CONNECTING.name(),
                null,
                TEST_TIMESTAMP,
                TEST_TIMESTAMP
        );
        var resolved = new InstrumentEntity(
                uid,
                TICKER,
                CLASS_CODE,
                "share",
                "Сбербанк",
                10,
                "RUB",
                true,
                TEST_TIMESTAMP
        );

        when(tinvestService.resolve(CLASS_CODE, TICKER)).thenReturn(resolved);
        when(storageService.getOrCreate(expectedStorageDto)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(expectedResponse);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(new CompletableFuture<>());

        SubscriptionResponse actual = subscriptionService.subscribe(request);

        assertThat(actual).isEqualTo(expectedResponse);
        verify(tinvestService).resolve(CLASS_CODE, TICKER);
        verify(storageService).getOrCreate(expectedStorageDto);
        verify(marketDataStreamManager).subscribeTradeAsync(
                eq(new Instrument(uid)),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                any(),
                any()
        );
    }

    @Test
    @DisplayName("23. subscribe: если resolve бросает SymbolNotFoundException, подписка прерывается и стрим не создается")
    void subscribe_whenSymbolNotFound_abortsAndDoesNotCreateStream() {
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);

        when(tinvestService.resolve(CLASS_CODE, TICKER))
                .thenThrow(new SymbolNotFoundException("Инструмент не найден: " + CLASS_CODE + ":" + TICKER));

        assertThatThrownBy(() -> subscriptionService.subscribe(request))
                .isInstanceOf(SymbolNotFoundException.class)
                .hasMessageContaining(TICKER);

        verify(tinvestService).resolve(CLASS_CODE, TICKER);
        verifyNoInteractions(marketDataStreamManager);
        verify(storageService, never()).getOrCreate(any());
    }

    @Test
    @DisplayName("24. subscribe: передает в хранилище канонические classCode и ticker из InstrumentEntity независимо от регистра запроса")
    void subscribe_whenLowerCaseInput_passesCanonicalInstrumentFieldsToStorage() {
        String uid = "uid-sim7-999";
        var request = new CreateSubscriptionRequest("spbfut", "sim7", CHANNEL);
        var resolved = new InstrumentEntity(
                uid, "SiM7", "SPBFUT", "futures", "Si-6.27", 1, "RUB", true, TEST_TIMESTAMP
        );
        var expectedDto = new ResolvedSubscriptionDto("SPBFUT", "SiM7", uid, CHANNEL);
        var entity = new SubscriptionEntity(
                TEST_ID, "SPBFUT", CHANNEL, "SiM7", uid, Status.CONNECTING, null, TEST_TIMESTAMP, TEST_TIMESTAMP, 1
        );

        when(tinvestService.resolve("spbfut", "sim7")).thenReturn(resolved);
        when(storageService.getOrCreate(expectedDto)).thenReturn(entity);
        when(mapper.toDto(entity)).thenReturn(createResponse(Status.CONNECTING));
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(new CompletableFuture<>());

        subscriptionService.subscribe(request);

        verify(tinvestService).resolve("spbfut", "sim7");
        verify(storageService).getOrCreate(expectedDto);
    }

    // =========================================================================
    // Группа 8: Kafka Raw Data Publishing & Partition Key
    // =========================================================================

    @Test
    @DisplayName("25. subscribe: повторный subscribe на FAILED-подписку (refCount >= 1) запускает стрим после сброса в CONNECTING")
    void subscribe_whenResubscribeAfterFailed_startsStreamSubscription() {
        // upsertAndIncrement вернул CONNECTING с refCount=2 (FAILED-запись сброшена в CONNECTING)
        var request = new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL);
        var resolvedDto = new ResolvedSubscriptionDto(CLASS_CODE, TICKER, INSTRUMENT_UID, CHANNEL);
        SubscriptionEntity entityConnecting2 = createEntity(Status.CONNECTING, 2);
        SubscriptionResponse expectedResponse = createResponse(Status.CONNECTING);

        when(storageService.getOrCreate(resolvedDto)).thenReturn(entityConnecting2);
        when(mapper.toDto(entityConnecting2)).thenReturn(expectedResponse);
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(SubscriptionStatus.OK));

        SubscriptionResponse actual = subscriptionService.subscribe(request);

        assertThat(actual).isEqualTo(expectedResponse);
        // Стрим должен быть запущен, так как status == CONNECTING
        verify(marketDataStreamManager).subscribeTradeAsync(
                eq(INSTRUMENT),
                eq(TradeSourceType.TRADE_SOURCE_ALL),
                eq(false),
                any(),
                any()
        );
        verify(storageService).markActive(TEST_ID);
    }

    @Test
    @DisplayName("26. onTrade: формирует ключ партиционирования classCode:TRADE:ticker и отправляет сырой protobuf в Kafka")
    void onTrade_correctlyResolvesExchangeAndPublishesToKafka() {
        var tradeMoex = Trade.newBuilder().setInstrumentUid("uid-moex").setClassCode("TQBR").setTicker("SBER").build();
        var tradeSpb = Trade.newBuilder().setInstrumentUid("uid-spb").setClassCode("SPBXM").setTicker("DIOD").build();
        var tradeUnknown = Trade.newBuilder().setInstrumentUid("uid-unk").setClassCode("XYZ").setTicker("TEST").build();

        var wrapperMoex = mock(TradeWrapper.class);
        var wrapperSpb = mock(TradeWrapper.class);
        var wrapperUnknown = mock(TradeWrapper.class);

        when(wrapperMoex.getOriginal()).thenReturn(tradeMoex);
        when(wrapperSpb.getOriginal()).thenReturn(tradeSpb);
        when(wrapperUnknown.getOriginal()).thenReturn(tradeUnknown);

        ArgumentCaptor<OnNextListener<TradeWrapper>> captor = ArgumentCaptor.captor();
        when(storageService.getOrCreate(any())).thenReturn(createEntity(Status.ACTIVE, 1));
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(SubscriptionStatus.OK));

        subscriptionService.subscribe(new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL));
        verify(marketDataStreamManager).subscribeTradeAsync(any(), any(), anyBoolean(), captor.capture(), any());

        OnNextListener<TradeWrapper> listener = captor.getValue();
        listener.onNext(wrapperMoex);
        listener.onNext(wrapperSpb);
        listener.onNext(wrapperUnknown);

        verify(kafkaProducer).send(RAW_TOPIC, "TQBR:TRADE:SBER", tradeMoex.toByteArray());
        verify(kafkaProducer).send(RAW_TOPIC, "SPBXM:TRADE:DIOD", tradeSpb.toByteArray());
        verify(kafkaProducer).send(RAW_TOPIC, "XYZ:TRADE:TEST", tradeUnknown.toByteArray());
    }

    @Test
    @DisplayName("27. buildPartitionKey: сохраняет точный classCode и ticker в ключе партиционирования для любых режимов торгов")
    void resolveExchange_correctlyClassifiesNewClassCodes() {
        when(storageService.getOrCreate(any())).thenReturn(createEntity(Status.ACTIVE, 1));
        when(marketDataStreamManager.subscribeTradeAsync(any(), any(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(SubscriptionStatus.OK));
        subscriptionService.subscribe(new CreateSubscriptionRequest(CLASS_CODE, TICKER, CHANNEL));

        ArgumentCaptor<OnNextListener<TradeWrapper>> captor = ArgumentCaptor.captor();
        verify(marketDataStreamManager).subscribeTradeAsync(any(), any(), anyBoolean(), captor.capture(), any());
        OnNextListener<TradeWrapper> listener = captor.getValue();

        Trade t1 = Trade.newBuilder().setInstrumentUid("u1").setClassCode("SPBDMFUT").setTicker("T1").build();
        var w1 = mock(TradeWrapper.class);
        when(w1.getOriginal()).thenReturn(t1);
        listener.onNext(w1);

        Trade t2 = Trade.newBuilder().setInstrumentUid("u2").setClassCode("MTQR").setTicker("T2").build();
        var w2 = mock(TradeWrapper.class);
        when(w2.getOriginal()).thenReturn(t2);
        listener.onNext(w2);

        Trade t3 = Trade.newBuilder().setInstrumentUid("u3").setClassCode("TQOY").setTicker("T3").build();
        var w3 = mock(TradeWrapper.class);
        when(w3.getOriginal()).thenReturn(t3);
        listener.onNext(w3);

        Trade t4 = Trade.newBuilder().setInstrumentUid("u4").setClassCode("SPBXM").setTicker("T4").build();
        var w4 = mock(TradeWrapper.class);
        when(w4.getOriginal()).thenReturn(t4);
        listener.onNext(w4);

        Trade t5 = Trade.newBuilder().setInstrumentUid("u5").setClassCode("SPBHKEX").setTicker("T5").build();
        var w5 = mock(TradeWrapper.class);
        when(w5.getOriginal()).thenReturn(t5);
        listener.onNext(w5);

        Trade t6 = Trade.newBuilder().setInstrumentUid("u6").setClassCode("XYZ").setTicker("T6").build();
        var w6 = mock(TradeWrapper.class);
        when(w6.getOriginal()).thenReturn(t6);
        listener.onNext(w6);

        verify(kafkaProducer).send(RAW_TOPIC, "SPBDMFUT:TRADE:T1", t1.toByteArray());
        verify(kafkaProducer).send(RAW_TOPIC, "MTQR:TRADE:T2", t2.toByteArray());
        verify(kafkaProducer).send(RAW_TOPIC, "TQOY:TRADE:T3", t3.toByteArray());
        verify(kafkaProducer).send(RAW_TOPIC, "SPBXM:TRADE:T4", t4.toByteArray());
        verify(kafkaProducer).send(RAW_TOPIC, "SPBHKEX:TRADE:T5", t5.toByteArray());
        verify(kafkaProducer).send(RAW_TOPIC, "XYZ:TRADE:T6", t6.toByteArray());
    }
}
