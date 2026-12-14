package ru.datacollector.streaming;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.tinkoff.piapi.contract.v1.MarketDataRequest;
import ru.tinkoff.piapi.contract.v1.SubscribeTradesResponse;
import ru.tinkoff.piapi.contract.v1.Trade;
import ru.tinkoff.piapi.contract.v1.TradeSourceType;
import ru.tinkoff.piapi.contract.v1.TradeSubscription;
import ru.ttech.piapi.core.connector.ConnectorConfiguration;
import ru.ttech.piapi.core.connector.ServiceStubFactory;
import ru.ttech.piapi.core.connector.streaming.StreamServiceStubFactory;
import ru.ttech.piapi.core.connector.streaming.listeners.OnNextListener;
import ru.ttech.piapi.core.impl.marketdata.MarketDataResponseType;
import ru.ttech.piapi.core.impl.marketdata.subscription.Instrument;
import ru.ttech.piapi.core.impl.marketdata.subscription.MarketDataSubscriptionResult;
import ru.ttech.piapi.core.impl.marketdata.subscription.SubscriptionResultMapper;
import ru.ttech.piapi.core.impl.marketdata.subscription.SubscriptionStatus;
import ru.ttech.piapi.core.impl.marketdata.wrapper.OpenInterestWrapper;
import ru.ttech.piapi.core.impl.marketdata.wrapper.TradeWrapper;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class DataCollectorMarketDataStreamManagerTest {

    private static final String FIGI = "BBG004730N88";
    private static final Instrument INSTRUMENT = new Instrument(FIGI);
    private static final Instrument INSTRUMENT_2 = new Instrument("SBER");

    private static final OnNextListener<TradeWrapper> NOOP_TRADE_LISTENER = Objects::requireNonNull;
    private static final OnNextListener<OpenInterestWrapper> NOOP_OI_LISTENER = Objects::requireNonNull;

    @Mock
    private StreamServiceStubFactory streamFactory;

    @Mock
    private ServiceStubFactory serviceStubFactory;

    @Mock
    private ConnectorConfiguration connectorConfiguration;

    @Mock
    private ExecutorService executorService;

    @Mock
    private ScheduledExecutorService scheduledExecutorService;

    private StubMarketDataStreamManager manager;

    @BeforeEach
    void setUp() {
        doReturn(serviceStubFactory).when(streamFactory).getServiceStubFactory();
        doReturn(connectorConfiguration).when(serviceStubFactory).getConfiguration();

        manager = new StubMarketDataStreamManager(
                streamFactory,
                executorService,
                scheduledExecutorService
        );
    }

    // =========================================================================
    // Группа 1: Управление жизненным циклом (SmartLifecycle)
    // =========================================================================

    @Test
    @DisplayName("1. start() переводит статус в running, а stop() останавливает менеджер и очищает делегаты")
    void startAndStop_shouldManageRunningState() {
        assertThat(manager.isRunning()).isFalse();
        manager.stop();
        assertThat(manager.isRunning()).isFalse();

        var spyManager = spy(manager);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT);
        var okResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi(FIGI)
                        .setInstrumentUid(FIGI)
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        doReturn(CompletableFuture.completedFuture(okResult)).when(spyManager).subscribe(any(), any(), any());

        spyManager.start();
        assertThat(spyManager.isRunning()).isTrue();

        spyManager.subscribeTradeAsync(INSTRUMENT, TradeSourceType.TRADE_SOURCE_ALL, false, NOOP_TRADE_LISTENER, NOOP_OI_LISTENER).join();
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);
        OnNextListener<TradeWrapper> oldTradeDelegate = spyManager.getTradeListeners().getFirst();
        OnNextListener<OpenInterestWrapper> oldOiDelegate = spyManager.getOpenInterestListeners().getFirst();
        var streamWrapper = mock(ru.ttech.piapi.core.impl.marketdata.MarketDataStreamWrapper.class);
        spyManager.addStreamWrapper(streamWrapper);

        spyManager.stop();
        verify(streamWrapper).disconnect();
        assertThat(spyManager.isRunning()).isFalse();
        assertThat(spyManager.getTradeListeners()).isEmpty();
        assertThat(spyManager.getOpenInterestListeners()).isEmpty();

        spyManager.subscribeTradeAsync(INSTRUMENT, TradeSourceType.TRADE_SOURCE_ALL, false, NOOP_TRADE_LISTENER, NOOP_OI_LISTENER).join();
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);
        assertThat(spyManager.getTradeListeners().getFirst()).isNotSameAs(oldTradeDelegate);
        assertThat(spyManager.getOpenInterestListeners().getFirst()).isNotSameAs(oldOiDelegate);
    }

    @Test
    @DisplayName("2. Повторный вызов start() игнорируется (идемпотентность)")
    void start_shouldBeIdempotent() {
        manager.start();
        assertThat(manager.isRunning()).isTrue();
        verify(executorService, times(6)).submit(any(Runnable.class));

        manager.start();

        assertThat(manager.isRunning()).isTrue();
        verify(executorService, times(6)).submit(any(Runnable.class));
    }

    @Test
    @DisplayName("3. Повторный вызов stop() игнорируется (идемпотентность)")
    void stop_shouldBeIdempotent() {
        manager.start();
        assertThat(manager.isRunning()).isTrue();

        manager.stop();
        assertThat(manager.isRunning()).isFalse();

        manager.stop();

        assertThat(manager.isRunning()).isFalse();
    }

    // =========================================================================
    // Группа 2: Бизнес-логика пакетных подписок (subscribeTradesBatchAsync)
    // =========================================================================

    @Test
    @DisplayName("4. Если инструмент уже в стриме, возвращается немедленный OK без сетевого вызова")
    void subscribeTradesBatchAsync_whenAlreadySubscribed_shouldReturnImmediateOk() {
        var spyManager = spy(manager);
        doReturn(true).when(spyManager).isSubscribedTrades(INSTRUMENT);

        CompletableFuture<MarketDataSubscriptionResult> future = spyManager.subscribeTradesBatchAsync(
                Set.of(INSTRUMENT),
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                NOOP_TRADE_LISTENER,
                NOOP_OI_LISTENER
        );

        assertThat(future).isCompleted();
        MarketDataSubscriptionResult result = future.join();
        assertThat(result).isNotNull();
        assertThat(result.getResponseType()).isEqualTo(MarketDataResponseType.TRADE);
        assertThat(result.getSubscriptionStatusMap()).containsExactlyEntriesOf(Map.of(INSTRUMENT, SubscriptionStatus.OK));
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);
    }

    @Test
    @DisplayName("5. Если инструмент новый, слушатели регистрируются в коллбэке успешной сетевой подписки")
    void subscribeTradesBatchAsync_whenNewInstrument_shouldRegisterListenersOnSuccess() {
        var spyManager = spy(manager);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT);

        var realisticResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi(FIGI)
                        .setInstrumentUid("uid-sber-real")
                        .setTicker("SBER")
                        .setClassCode("TQBR")
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        doReturn(CompletableFuture.completedFuture(realisticResult))
                .when(spyManager).subscribe(any(), any(), any());

        CompletableFuture<MarketDataSubscriptionResult> future = spyManager.subscribeTradesBatchAsync(
                Set.of(INSTRUMENT),
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                NOOP_TRADE_LISTENER,
                NOOP_OI_LISTENER
        );

        assertThat(future).isCompleted();
        MarketDataSubscriptionResult result = future.join();
        assertThat(result).isNotNull();
        assertThat(result.getResponseType()).isEqualTo(MarketDataResponseType.TRADE);
        assertThat(result.getSubscriptionStatusMap().entrySet())
                .anyMatch(e -> e.getKey().sharesIdWith(INSTRUMENT) && e.getValue() == SubscriptionStatus.OK);
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);
    }

    @Test
    @DisplayName("6. Ошибка gRPC: при сбое сетевого стрима фьючер завершается с ошибкой, а слушатели не сохраняются")
    void subscribeTradesBatchAsync_whenGrpcFails_shouldNotRegisterListenersAndFailFuture() {
        var spyManager = spy(manager);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT);

        doReturn(CompletableFuture.failedFuture(new RuntimeException("gRPC network error")))
                .when(spyManager).subscribe(any(), any(), any());

        CompletableFuture<MarketDataSubscriptionResult> future = spyManager.subscribeTradesBatchAsync(
                Set.of(INSTRUMENT),
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                NOOP_TRADE_LISTENER,
                NOOP_OI_LISTENER
        );

        assertThat(future).failsWithin(1, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(RuntimeException.class)
                .withMessageContaining("gRPC network error");
        assertThat(spyManager.getTradeListeners()).isEmpty();
        assertThat(spyManager.getOpenInterestListeners()).isEmpty();
    }

    @Test
    @DisplayName("7. Идемпотентность регистрации: повторная подписка на уже активный инструмент не должна дублировать слушателей")
    void subscribeTradesBatchAsync_whenAlreadySubscribed_shouldNotDuplicateListeners() {
        var spyManager = spy(manager);
        doReturn(true).when(spyManager).isSubscribedTrades(INSTRUMENT);

        for (int i = 0; i < 3; i++) {
            CompletableFuture<MarketDataSubscriptionResult> future = spyManager.subscribeTradesBatchAsync(
                    Set.of(INSTRUMENT),
                    TradeSourceType.TRADE_SOURCE_ALL,
                    false,
                    NOOP_TRADE_LISTENER,
                    NOOP_OI_LISTENER
            );
            assertThat(future).isCompleted();
        }

        assertThat(spyManager.getTradeListeners())
                .as("Повторные вызовы subscribeTradesBatchAsync не должны приводить к дублированию слушателей одного стрима")
                .hasSize(1);
        assertThat(spyManager.getOpenInterestListeners())
                .as("Повторные вызовы subscribeTradesBatchAsync не должны приводить к дублированию слушателей открытого интереса")
                .hasSize(1);
    }

    // =========================================================================
    // Группа 3: Многопоточность и дефект #25 (ConcurrentModificationException)
    // =========================================================================

    @Test
    @DisplayName("8. Потокобезопасность: параллельное добавление слушателей во время итерации воркера не приводит к ConcurrentModificationException")
    void concurrentListenerRegistration_underActiveIteration_shouldNotThrowException()
            throws InterruptedException, ExecutionException, TimeoutException {
        var spyManager = spy(manager);
        doReturn(true).when(spyManager).isSubscribedTrades(any(Instrument.class));

        List<OnNextListener<TradeWrapper>> tradeListeners = spyManager.getTradeListeners();

        for (int i = 0; i < 20; i++) {
            tradeListeners.add(NOOP_TRADE_LISTENER);
        }

        Trade realTrade = Trade.newBuilder()
                .setFigi(FIGI)
                .setInstrumentUid(FIGI)
                .build();
        TradeWrapper mockTrade = mock(TradeWrapper.class);
        doReturn(realTrade).when(mockTrade).getOriginal();

        AtomicReference<RuntimeException> iterationException = new AtomicReference<>();
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch stopLatch = new CountDownLatch(1);
        int threadCount = 10;
        CountDownLatch clientDoneLatch = new CountDownLatch(threadCount * 50);

        try (ExecutorService pool = Executors.newFixedThreadPool(threadCount + 1)) {
            Future<?> workerFuture = pool.submit(() -> {
                try {
                    if (!startLatch.await(5, TimeUnit.SECONDS)) return;
                    while (stopLatch.getCount() > 0) {
                        tradeListeners.forEach(l -> l.onNext(mockTrade));
                    }
                } catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                } catch (RuntimeException e) {
                    iterationException.set(e);
                }
            });

            startLatch.countDown();

            for (int i = 0; i < threadCount * 50; i++) {
                pool.execute(() -> {
                    try {
                        var _ = spyManager.subscribeTradesBatchAsync(
                                Set.of(INSTRUMENT),
                                TradeSourceType.TRADE_SOURCE_ALL,
                                false,
                                NOOP_TRADE_LISTENER,
                                NOOP_OI_LISTENER
                        );
                    } finally {
                        clientDoneLatch.countDown();
                    }
                });
            }

            boolean clientsCompleted = clientDoneLatch.await(5, TimeUnit.SECONDS);
            assertThat(clientsCompleted).as("Все клиенты должны успешно завершить регистрацию").isTrue();
            stopLatch.countDown();
            workerFuture.get(2, TimeUnit.SECONDS);
        }

        assertThat(iterationException.get())
                .as("Воркер SDK должен работать стабильно без выброса исключений при конкурентной модификации")
                .isNull();
    }

    @Test
    @DisplayName("9. Потокобезопасность (детерминированная): добавление слушателя блокируется до окончания обхода forEach воркером")
    void concurrentRegistration_blockedDuringWorkerIteration_provesMutualExclusion()
            throws InterruptedException, ExecutionException, TimeoutException {
        var spyManager = spy(manager);
        doReturn(true).when(spyManager).isSubscribedTrades(any(Instrument.class));

        List<OnNextListener<TradeWrapper>> tradeListeners = spyManager.getTradeListeners();

        CountDownLatch insideIterationLatch = new CountDownLatch(1);
        CountDownLatch releaseIterationLatch = new CountDownLatch(1);

        tradeListeners.add(trade -> {
            if (trade != null) insideIterationLatch.countDown();
            try {
                if (!releaseIterationLatch.await(2, TimeUnit.SECONDS)) Thread.currentThread().interrupt();
            } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
            }
        });

        TradeWrapper mockTrade = mock(TradeWrapper.class);

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<?> workerFuture = pool.submit(() -> tradeListeners.forEach(l -> l.onNext(mockTrade)));

            boolean entered = insideIterationLatch.await(1, TimeUnit.SECONDS);
            assertThat(entered).isTrue();

            CountDownLatch clientStartedLatch = new CountDownLatch(1);
            Future<?> clientFuture = pool.submit(() -> {
                clientStartedLatch.countDown();
                var _ = spyManager.subscribeTradesBatchAsync(
                        Set.of(INSTRUMENT),
                        TradeSourceType.TRADE_SOURCE_ALL,
                        false,
                        NOOP_TRADE_LISTENER,
                        NOOP_OI_LISTENER
                );
            });

            assertThat(clientStartedLatch.await(1, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> clientFuture.get(50, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);

            releaseIterationLatch.countDown();

            workerFuture.get(2, TimeUnit.SECONDS);
            clientFuture.get(2, TimeUnit.SECONDS);

            assertThat(clientFuture).isDone();
        }
    }

    // =========================================================================
    // Группа 4: Новые контракты Live (single) и Recovery (batch) подписок
    // =========================================================================

    @Test
    @DisplayName("10. subscribeTradeAsync: при уже активной подписке возвращает немедленный OK")
    void subscribeTradeAsync_whenAlreadySubscribed_shouldReturnImmediateOk() {
        var spyManager = spy(manager);
        doReturn(true).when(spyManager).isSubscribedTrades(INSTRUMENT);

        CompletableFuture<SubscriptionStatus> future = spyManager.subscribeTradeAsync(
                INSTRUMENT,
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                NOOP_TRADE_LISTENER,
                NOOP_OI_LISTENER
        );

        assertThat(future).isCompleted();
        assertThat(future.join()).isEqualTo(SubscriptionStatus.OK);
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);
    }

    @Test
    @DisplayName("11. subscribeTradeAsync: для нового инструмента запрашивает стрим и сопоставляет контрактный ответ SDK через sharesIdWith")
    void subscribeTradeAsync_whenNewInstrument_shouldReturnStatusFromNetwork() {
        var spyManager = spy(manager);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT);

        var realisticResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi(FIGI)
                        .setInstrumentUid("test-uid-456")
                        .setTicker("SBER")
                        .setClassCode("TQBR")
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        doReturn(CompletableFuture.completedFuture(realisticResult))
                .when(spyManager).subscribe(any(), any(), any());

        CompletableFuture<SubscriptionStatus> future = spyManager.subscribeTradeAsync(
                INSTRUMENT,
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                NOOP_TRADE_LISTENER,
                NOOP_OI_LISTENER
        );

        assertThat(future).isCompleted();
        assertThat(future.join()).isEqualTo(SubscriptionStatus.OK);
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);
    }

    @Test
    @DisplayName("12. subscribeTradesBatchAsync: для смешанного набора объединяет активные и новые инструменты без ложного FAILED")
    void subscribeTradesBatchAsync_whenMixedInstruments_shouldMergeActiveInstrumentsWithOkStatus() {
        var spyManager = spy(manager);
        doReturn(true).when(spyManager).isSubscribedTrades(INSTRUMENT);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT_2);

        var realisticNetworkResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730N89")
                        .setInstrumentUid("SBER")
                        .setTicker("SBER")
                        .setClassCode("TQBR")
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        doReturn(CompletableFuture.completedFuture(realisticNetworkResult))
                .when(spyManager).subscribe(any(), any(), any());

        CompletableFuture<MarketDataSubscriptionResult> future = spyManager.subscribeTradesBatchAsync(
                Set.of(INSTRUMENT, INSTRUMENT_2),
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                NOOP_TRADE_LISTENER,
                NOOP_OI_LISTENER
        );

        assertThat(future).isCompleted();
        MarketDataSubscriptionResult result = future.join();
        assertThat(result).isNotNull();
        assertThat(result.getSubscriptionStatusMap().entrySet())
                .anyMatch(e -> e.getKey().sharesIdWith(INSTRUMENT) && e.getValue() == SubscriptionStatus.OK)
                .anyMatch(e -> e.getKey().sharesIdWith(INSTRUMENT_2) && e.getValue() == SubscriptionStatus.OK);
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);
    }

    @Test
    @DisplayName("13. subscribeTradesBatchAsync: если все инструменты уже подписаны, возвращает OK без обращения в сеть")
    void subscribeTradesBatchAsync_whenAllAlreadySubscribed_shouldReturnImmediateOk() {
        var spyManager = spy(manager);
        doReturn(true).when(spyManager).isSubscribedTrades(INSTRUMENT);
        doReturn(true).when(spyManager).isSubscribedTrades(INSTRUMENT_2);

        CompletableFuture<MarketDataSubscriptionResult> future = spyManager.subscribeTradesBatchAsync(
                Set.of(INSTRUMENT, INSTRUMENT_2),
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                NOOP_TRADE_LISTENER,
                NOOP_OI_LISTENER
        );

        assertThat(future).isCompleted();
        MarketDataSubscriptionResult result = future.join();
        assertThat(result).isNotNull();
        assertThat(result.getSubscriptionStatusMap()).containsExactlyInAnyOrderEntriesOf(Map.of(
                INSTRUMENT, SubscriptionStatus.OK,
                INSTRUMENT_2, SubscriptionStatus.OK
        ));
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);
    }

    @Test
    @DisplayName("14. tradeSubscription: полный цикл рециклинга (subscribe -> unsubscribeTrades -> resubscribe) не дублирует слушателей и доставляет сделку ровно 1 раз")
    void tradeSubscription_fullLifecycle_subscribeUnsubscribeResubscribe_shouldNotDuplicateListenersOrDeliveries() {
        var spyManager = spy(manager);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT);

        var realisticResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi(FIGI)
                        .setInstrumentUid("test-uid-456")
                        .setTicker("SBER")
                        .setClassCode("TQBR")
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        doReturn(CompletableFuture.completedFuture(realisticResult))
                .when(spyManager).subscribe(any(), any(), any());

        AtomicInteger deliveryCount = new AtomicInteger(0);
        OnNextListener<TradeWrapper> countingListener = _ -> deliveryCount.incrementAndGet();

        CompletableFuture<SubscriptionStatus> firstFuture = spyManager.subscribeTradeAsync(
                INSTRUMENT,
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                countingListener,
                NOOP_OI_LISTENER
        );
        assertThat(firstFuture).isCompleted();
        assertThat(firstFuture.join()).isEqualTo(SubscriptionStatus.OK);
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);
        OnNextListener<TradeWrapper> oldTradeDelegate = spyManager.getTradeListeners().getFirst();
        OnNextListener<OpenInterestWrapper> oldOiDelegate = spyManager.getOpenInterestListeners().getFirst();

        // Шаг 2: отписка — слушатели должны быть удалены из context
        spyManager.unsubscribeTrades(Set.of(INSTRUMENT), false, TradeSourceType.TRADE_SOURCE_ALL);
        verify(spyManager).unsubscribe(
                org.mockito.ArgumentMatchers.eq(MarketDataResponseType.TRADE),
                org.mockito.ArgumentMatchers.eq(Set.of(INSTRUMENT)),
                any()
        );
        assertThat(spyManager.getTradeListeners())
                .as("После unsubscribeTrades слушатели должны быть полностью удалены из context")
                .isEmpty();
        assertThat(spyManager.getOpenInterestListeners())
                .as("После unsubscribeTrades OI-слушатели должны быть полностью удалены из context")
                .isEmpty();

        // Шаг 3: повторная подписка — ровно 1 новый слушатель (не старый и не 2!)
        CompletableFuture<SubscriptionStatus> secondFuture = spyManager.subscribeTradeAsync(
                INSTRUMENT,
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                countingListener,
                NOOP_OI_LISTENER
        );
        assertThat(secondFuture).isCompleted();
        assertThat(secondFuture.join()).isEqualTo(SubscriptionStatus.OK);
        assertThat(spyManager.getTradeListeners())
                .as("После повторной подписки в context должен быть ровно 1 делегат (не 2!)")
                .hasSize(1);
        assertThat(spyManager.getTradeListeners().getFirst()).isNotSameAs(oldTradeDelegate);
        assertThat(spyManager.getOpenInterestListeners().getFirst()).isNotSameAs(oldOiDelegate);

        // Шаг 4: входящая сделка доставляется ровно 1 раз (нет дублирования)
        Trade realTrade = Trade.newBuilder()
                .setFigi(FIGI)
                .setInstrumentUid(FIGI)
                .build();
        TradeWrapper mockTrade = mock(TradeWrapper.class);
        doReturn(realTrade).when(mockTrade).getOriginal();

        spyManager.getTradeListeners().forEach(l -> l.onNext(mockTrade));
        assertThat(deliveryCount.get())
                .as("Сделка должна доставляться ровно 1 раз (не 2!) после рециклинга")
                .isEqualTo(1);
    }

    @Test
    @DisplayName("15. unsubscribeTrades: отписка несуществующего инструмента не вызывает ошибок и сохраняет целостность")
    void unsubscribeTrades_whenInstrumentNotActive_shouldNotThrowException() {
        var spyManager = spy(manager);
        assertThatCode(() -> spyManager.unsubscribeTrades(
                Set.of(new Instrument("NON_EXISTING")),
                false,
                TradeSourceType.TRADE_SOURCE_ALL
        )).doesNotThrowAnyException();
    }

    // =========================================================================
    // Группа 5: Частичная отписка и отказ биржи
    // =========================================================================

    @Test
    @DisplayName("16. Частичная отписка: после отписки одного из двух инструментов сделки по нему не доставляются, по оставшемуся — ровно 1 раз")
    void unsubscribeTrades_partialUnsubscribe_shouldDeliverOnlyForRemainingInstrument() {
        var spyManager = spy(manager);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT_2);

        var realisticResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi(FIGI)
                        .setInstrumentUid("uid-1-real")
                        .setTicker("T1")
                        .setClassCode("TQBR")
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730N89")
                        .setInstrumentUid("SBER")
                        .setTicker("SBER")
                        .setClassCode("TQBR")
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        doReturn(CompletableFuture.completedFuture(realisticResult))
                .when(spyManager).subscribe(any(), any(), any());

        AtomicInteger deliveryCount1 = new AtomicInteger(0);
        AtomicInteger deliveryCount2 = new AtomicInteger(0);
        AtomicInteger oiDeliveryCount1 = new AtomicInteger(0);
        AtomicInteger oiDeliveryCount2 = new AtomicInteger(0);
        OnNextListener<TradeWrapper> countingListener = trade -> {
            String uid = trade.getOriginal().getInstrumentUid();
            if (FIGI.equals(uid)) deliveryCount1.incrementAndGet();
            if ("SBER".equals(uid)) deliveryCount2.incrementAndGet();
        };
        OnNextListener<OpenInterestWrapper> countingOiListener = oi -> {
            String uid = oi.getOriginal().getInstrumentUid();
            if (FIGI.equals(uid)) oiDeliveryCount1.incrementAndGet();
            if ("SBER".equals(uid)) oiDeliveryCount2.incrementAndGet();
        };

        spyManager.subscribeTradesBatchAsync(
                Set.of(INSTRUMENT, INSTRUMENT_2),
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                countingListener,
                countingOiListener
        ).join();
        assertThat(spyManager.getTradeListeners()).hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);

        // Отписываем только первый инструмент
        spyManager.unsubscribeTrades(Set.of(INSTRUMENT), false, TradeSourceType.TRADE_SOURCE_ALL);
        // Делегат должен остаться (второй инструмент ещё активен)
        assertThat(spyManager.getTradeListeners())
                .as("Делегат должен оставаться пока есть хотя бы один активный инструмент")
                .hasSize(1);
        assertThat(spyManager.getOpenInterestListeners()).hasSize(1);

        // Доставка: сделка по отписанному инструменту
        Trade trade1 = Trade.newBuilder().setFigi(FIGI).setInstrumentUid(FIGI).build();
        TradeWrapper mockTrade1 = mock(TradeWrapper.class);
        doReturn(trade1).when(mockTrade1).getOriginal();

        // Доставка: сделка по оставшемуся инструменту
        Trade trade2 = Trade.newBuilder().setFigi("SBER").setInstrumentUid("SBER").build();
        TradeWrapper mockTrade2 = mock(TradeWrapper.class);
        doReturn(trade2).when(mockTrade2).getOriginal();

        spyManager.getTradeListeners().forEach(l -> l.onNext(mockTrade1));
        spyManager.getTradeListeners().forEach(l -> l.onNext(mockTrade2));

        var oi1 = ru.tinkoff.piapi.contract.v1.OpenInterest.newBuilder().setInstrumentUid(FIGI).build();
        OpenInterestWrapper mockOi1 = mock(OpenInterestWrapper.class);
        doReturn(oi1).when(mockOi1).getOriginal();

        var oi2 = ru.tinkoff.piapi.contract.v1.OpenInterest.newBuilder().setInstrumentUid("SBER").build();
        OpenInterestWrapper mockOi2 = mock(OpenInterestWrapper.class);
        doReturn(oi2).when(mockOi2).getOriginal();

        spyManager.getOpenInterestListeners().forEach(l -> l.onNext(mockOi1));
        spyManager.getOpenInterestListeners().forEach(l -> l.onNext(mockOi2));

        assertThat(deliveryCount1.get())
                .as("Сделка по отписанному инструменту не должна доставляться")
                .isZero();
        assertThat(deliveryCount2.get())
                .as("Сделка по оставшемуся инструменту должна доставляться ровно 1 раз")
                .isEqualTo(1);
        assertThat(oiDeliveryCount1.get()).isZero();
        assertThat(oiDeliveryCount2.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("17. subscribeTradeAsync: при ответе биржи ERROR слушатель не регистрируется и инструмент не попадает в активные")
    void subscribeTradeAsync_whenExchangeReturnsError_shouldNotRegisterListener() {
        var spyManager = spy(manager);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT);

        var errorResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi(FIGI)
                        .setInstrumentUid(FIGI)
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_INSTRUMENT_NOT_FOUND)
                        .build())
                .build());
        doReturn(CompletableFuture.completedFuture(errorResult))
                .when(spyManager).subscribe(any(), any(), any());

        CompletableFuture<SubscriptionStatus> future = spyManager.subscribeTradeAsync(
                INSTRUMENT,
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                NOOP_TRADE_LISTENER,
                NOOP_OI_LISTENER
        );
        assertThat(future).isCompleted();
        assertThat(future.join()).isEqualTo(SubscriptionStatus.ERROR);
        assertThat(spyManager.getTradeListeners())
                .as("При ответе биржи ERROR слушатель не должен регистрироваться")
                .isEmpty();
        assertThat(spyManager.getOpenInterestListeners())
                .as("При ответе биржи ERROR OI-слушатель не должен регистрироваться")
                .isEmpty();
    }

    @Test
    @DisplayName("18. subscribeTradesBatchAsync: при частичном ERROR от биржи слушатель регистрируется только для инструментов с OK")
    void subscribeTradesBatchAsync_whenPartialError_shouldRegisterListenerOnlyForOkInstruments() {
        var spyManager = spy(manager);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT_2);

        // INSTRUMENT получает OK, INSTRUMENT_2 получает ERROR (INSTRUMENT_NOT_FOUND)
        var partialResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi(FIGI)
                        .setInstrumentUid("uid-1-real")
                        .setTicker("T1")
                        .setClassCode("TQBR")
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730N89")
                        .setInstrumentUid("SBER")
                        .setTicker("SBER")
                        .setClassCode("TQBR")
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_INSTRUMENT_NOT_FOUND)
                        .build())
                .build());
        doReturn(CompletableFuture.completedFuture(partialResult))
                .when(spyManager).subscribe(any(), any(), any());

        AtomicInteger deliveryCount1 = new AtomicInteger(0);
        AtomicInteger deliveryCount2 = new AtomicInteger(0);
        OnNextListener<TradeWrapper> countingListener = trade -> {
            String uid = trade.getOriginal().getInstrumentUid();
            if (FIGI.equals(uid)) deliveryCount1.incrementAndGet();
            if ("SBER".equals(uid)) deliveryCount2.incrementAndGet();
        };

        MarketDataSubscriptionResult result = spyManager.subscribeTradesBatchAsync(
                Set.of(INSTRUMENT, INSTRUMENT_2),
                TradeSourceType.TRADE_SOURCE_ALL,
                false,
                countingListener,
                NOOP_OI_LISTENER
        ).join();

        assertThat(result.getSubscriptionStatusMap().entrySet())
                .anyMatch(e -> e.getKey().sharesIdWith(INSTRUMENT) && e.getValue() == SubscriptionStatus.OK)
                .anyMatch(e -> e.getKey().sharesIdWith(INSTRUMENT_2) && e.getValue() == SubscriptionStatus.ERROR);
        // Слушатель должен быть зарегистрирован (есть хотя бы один OK инструмент)
        assertThat(spyManager.getTradeListeners()).hasSize(1);

        // Доставляем сделку по отклоненному инструменту — не должна доставляться
        Trade trade2 = Trade.newBuilder().setFigi("SBER").setInstrumentUid("SBER").build();
        TradeWrapper mockTrade2 = mock(TradeWrapper.class);
        doReturn(trade2).when(mockTrade2).getOriginal();
        spyManager.getTradeListeners().forEach(l -> l.onNext(mockTrade2));
        assertThat(deliveryCount2.get())
                .as("Сделка по отклоненному инструменту (ERROR) не должна доставляться")
                .isZero();

        // Доставляем сделку по принятому инструменту — должна доставляться 1 раз
        Trade trade1 = Trade.newBuilder().setFigi(FIGI).setInstrumentUid(FIGI).build();
        TradeWrapper mockTrade1 = mock(TradeWrapper.class);
        doReturn(trade1).when(mockTrade1).getOriginal();
        spyManager.getTradeListeners().forEach(l -> l.onNext(mockTrade1));
        assertThat(deliveryCount1.get())
                .as("Сделка по принятому инструменту (OK) должна доставляться ровно 1 раз")
                .isEqualTo(1);
    }

    @Test
    @DisplayName("19. subscribeTradeAsync: при null результате или несовпадающем инструменте возвращает ERROR")
    void subscribeTradeAsync_whenNullOrMismatchedInstrument_shouldReturnError() {
        var spyManager = spy(manager);
        doReturn(false).when(spyManager).isSubscribedTrades(INSTRUMENT);
        doReturn(CompletableFuture.completedFuture(null)).when(spyManager).subscribe(any(), any(), any());

        SubscriptionStatus nullStatus = spyManager.subscribeTradeAsync(
                INSTRUMENT, TradeSourceType.TRADE_SOURCE_ALL, false, NOOP_TRADE_LISTENER, NOOP_OI_LISTENER
        ).join();
        assertThat(nullStatus).isEqualTo(SubscriptionStatus.ERROR);

        var otherResult = SubscriptionResultMapper.map(SubscribeTradesResponse.newBuilder()
                .addTradeSubscriptions(TradeSubscription.newBuilder()
                        .setFigi("BBG004730N89")
                        .setInstrumentUid("SBER")
                        .setSubscriptionStatus(ru.tinkoff.piapi.contract.v1.SubscriptionStatus.SUBSCRIPTION_STATUS_SUCCESS)
                        .build())
                .build());
        doReturn(CompletableFuture.completedFuture(otherResult)).when(spyManager).subscribe(any(), any(), any());

        SubscriptionStatus mismatchedStatus = spyManager.subscribeTradeAsync(
                INSTRUMENT, TradeSourceType.TRADE_SOURCE_ALL, false, NOOP_TRADE_LISTENER, NOOP_OI_LISTENER
        ).join();
        assertThat(mismatchedStatus).isEqualTo(SubscriptionStatus.ERROR);
    }

    /**
     * Тестовый наследник для прямого доступа к унаследованному полю context родительского SDK
     * и открытия доступа к protected-методам для шпионажа в тестах.
     */
    static class StubMarketDataStreamManager extends DataCollectorMarketDataStreamManager {
        StubMarketDataStreamManager(StreamServiceStubFactory streamFactory,
                                   ExecutorService executorService,
                                   ScheduledExecutorService scheduledExecutorService) {
            super(streamFactory, executorService, scheduledExecutorService);
        }

        List<OnNextListener<TradeWrapper>> getTradeListeners() {
            return this.context.getOnTradeListeners();
        }

        List<OnNextListener<OpenInterestWrapper>> getOpenInterestListeners() {
            return this.context.getOnOpenInterestListeners();
        }

        void addStreamWrapper(ru.ttech.piapi.core.impl.marketdata.MarketDataStreamWrapper wrapper) {
            this.streamWrappers.add(wrapper);
        }

        @Override
        public CompletableFuture<MarketDataSubscriptionResult> subscribe(
                MarketDataResponseType type,
                Set<Instrument> instruments,
                Function<List<Instrument>, MarketDataRequest> requestBuilder) {
            return super.subscribe(type, instruments, requestBuilder);
        }
    }
}