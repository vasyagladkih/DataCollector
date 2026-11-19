package ru.datacollector.streaming;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import ru.tinkoff.piapi.contract.v1.MarketDataRequest;
import ru.tinkoff.piapi.contract.v1.SubscriptionAction;
import ru.tinkoff.piapi.contract.v1.TradeSourceType;
import ru.ttech.piapi.core.connector.streaming.StreamServiceStubFactory;
import ru.ttech.piapi.core.connector.streaming.listeners.OnNextListener;
import ru.ttech.piapi.core.impl.marketdata.MarketDataResponseType;
import ru.ttech.piapi.core.impl.marketdata.MarketDataStreamManager;
import ru.ttech.piapi.core.impl.marketdata.subscription.Instrument;
import ru.ttech.piapi.core.impl.marketdata.subscription.InstrumentMapper;
import ru.ttech.piapi.core.impl.marketdata.subscription.MarketDataSubscriptionResult;
import ru.ttech.piapi.core.impl.marketdata.subscription.RequestAction;
import ru.ttech.piapi.core.impl.marketdata.subscription.SubscriptionStatus;
import ru.ttech.piapi.core.impl.marketdata.util.MarketDataRequestBuilder;
import ru.ttech.piapi.core.impl.marketdata.wrapper.OpenInterestWrapper;
import ru.ttech.piapi.core.impl.marketdata.wrapper.TradeWrapper;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Кастомный менеджер стримов рыночных данных, расширяющий базовый функционал T-Invest SDK.
 * Предоставляет асинхронный доступ к результатам подписки через {@link CompletableFuture}
 * и управляет своим жизненным циклом в контексте Spring через {@link SmartLifecycle}.
 *
 * <p>Гарантирует отсутствие дублирования слушателей при рециклинге подписок:
 * для каждого пользовательского слушателя регистрируется ровно один делегат,
 * который фильтрует события по текущему набору активных инструментов.</p>
 */
@Slf4j
@Component
public class DataCollectorMarketDataStreamManager
        extends MarketDataStreamManager
        implements SmartLifecycle {

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Set<Instrument> activeTradeInstruments = ConcurrentHashMap.newKeySet();
    private final Set<Instrument> activeOiInstruments = ConcurrentHashMap.newKeySet();

    /**
     * Реестр зарегистрированных делегатов сделок:
     * пользовательский слушатель -> делегат, добавленный в context.getOnTradeListeners().
     * Обеспечивает идемпотентность регистрации и корректную отписку при рециклинге.
     */
    private final ConcurrentHashMap<OnNextListener<TradeWrapper>, OnNextListener<TradeWrapper>>
            registeredTradeListeners = new ConcurrentHashMap<>();

    /**
     * Реестр зарегистрированных делегатов открытого интереса:
     * пользовательский слушатель -> делегат, добавленный в context.getOnOpenInterestListeners().
     */
    private final ConcurrentHashMap<OnNextListener<OpenInterestWrapper>, OnNextListener<OpenInterestWrapper>>
            registeredOiListeners = new ConcurrentHashMap<>();

    public DataCollectorMarketDataStreamManager(
            StreamServiceStubFactory streamFactory,
            @Qualifier("marketDataStreamManagerExecutorService") ExecutorService executorService,
            @Qualifier("streamHealthCheckScheduledExecutorService") ScheduledExecutorService scheduledExecutorService
    ) {
        super(streamFactory, executorService, scheduledExecutorService);
    }

    @Override
    public void start() {
        if (running.compareAndSet(false, true)) {
            log.info("Запуск DataCollectorMarketDataStreamManager и очередей обработки данных...");
            super.start();
        }
    }

    @Override
    public void stop() {
        if (running.compareAndSet(true, false)) {
            log.info("Остановка DataCollectorMarketDataStreamManager и закрытие gRPC-стримов...");
            try {
                super.shutdown();
            } catch (Exception e) {
                log.error("Ошибка при остановке DataCollectorMarketDataStreamManager", e);
            } finally {
                clearAllDelegates();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    /**
     * Асинхронная единичная подписка на сделки для одного инструмента (Live-режим).
     *
     * @param instrument              инструмент
     * @param tradeSourceType         тип источника сделок
     * @param withOpenInterest        флаг открытого интереса
     * @param onTradeListener         слушатель сделок
     * @param onOpenInterestListener  слушатель открытого интереса
     * @return фьючер со статусом подписки (OK, ERROR и т.д.)
     */
    public CompletableFuture<SubscriptionStatus> subscribeTradeAsync(
            Instrument instrument,
            TradeSourceType tradeSourceType,
            boolean withOpenInterest,
            OnNextListener<TradeWrapper> onTradeListener,
            OnNextListener<OpenInterestWrapper> onOpenInterestListener
    ) {
        var instruments = Set.of(instrument);

        if (isSubscribedTrades(instrument)) {
            registerTradeDelegate(instruments, onTradeListener);
            registerOiDelegate(instruments, onOpenInterestListener);
            return CompletableFuture.completedFuture(SubscriptionStatus.OK);
        }

        Function<List<Instrument>, MarketDataRequest> requestBuilder = instrumentsSublist ->
                MarketDataRequestBuilder.buildTradesRequest(
                        instrumentsSublist,
                        tradeSourceType,
                        withOpenInterest,
                        SubscriptionAction.SUBSCRIPTION_ACTION_SUBSCRIBE
                );

        return subscribe(MarketDataResponseType.TRADE, instruments, requestBuilder)
                .whenComplete((subscriptionResult, throwable) -> {
                    if (throwable != null) {
                        log.error("Ошибка при подписке на сделки для инструмента: {}", instrument, throwable);
                        return;
                    }
                    if (subscriptionResult == null) return;
                    boolean anyOk = subscriptionResult.getSubscriptionStatusMap().entrySet().stream()
                            .anyMatch(e -> e.getKey().sharesIdWith(instrument)
                                    && e.getValue() == SubscriptionStatus.OK);
                    if (!anyOk) return;
                    registerTradeDelegate(instruments, onTradeListener);
                    registerOiDelegate(instruments, onOpenInterestListener);
                })
                .thenApply(result -> {
                    if (result == null || result.getSubscriptionStatusMap() == null) return SubscriptionStatus.ERROR;
                    return result.getSubscriptionStatusMap().entrySet().stream()
                            .filter(entry -> entry.getKey().sharesIdWith(instrument))
                            .map(Map.Entry::getValue)
                            .findFirst()
                            .orElse(SubscriptionStatus.ERROR);
                });
    }

    /**
     * Асинхронная пакетная подписка на сделки для набора инструментов (Crash Recovery режим).
     * Если часть инструментов уже активна в стриме, сетевой запрос отправляется только для новых,
     * а их статус OK объединяется с ответом биржи, предотвращая потерю подписок.
     *
     * @param instruments             набор инструментов
     * @param tradeSourceType         тип источника сделок
     * @param withOpenInterest        флаг открытого интереса
     * @param onTradeListener         слушатель сделок
     * @param onOpenInterestListener  слушатель открытого интереса
     * @return фьючер с детальным объединенным результатом подписки для всех запрошенных инструментов
     */
    public CompletableFuture<MarketDataSubscriptionResult> subscribeTradesBatchAsync(
            Set<Instrument> instruments,
            TradeSourceType tradeSourceType,
            boolean withOpenInterest,
            OnNextListener<TradeWrapper> onTradeListener,
            OnNextListener<OpenInterestWrapper> onOpenInterestListener
    ) {
        var alreadySubscribed = instruments.stream()
                .filter(this::isSubscribedTrades)
                .collect(Collectors.toUnmodifiableSet());

        var needNetworkSubscription = instruments.stream()
                .filter(instrument -> !alreadySubscribed.contains(instrument))
                .collect(Collectors.toUnmodifiableSet());

        if (needNetworkSubscription.isEmpty()) {
            registerTradeDelegate(instruments, onTradeListener);
            registerOiDelegate(instruments, onOpenInterestListener);

            return CompletableFuture.completedFuture(new MarketDataSubscriptionResult(
                    RequestAction.SUBSCRIBE,
                    MarketDataResponseType.TRADE,
                    instruments.stream().collect(Collectors.toMap(
                            i -> i,
                            _ -> SubscriptionStatus.OK
                    ))
            ));
        }

        Function<List<Instrument>, MarketDataRequest> requestBuilder = instrumentsSublist ->
                MarketDataRequestBuilder.buildTradesRequest(
                        instrumentsSublist,
                        tradeSourceType,
                        withOpenInterest,
                        SubscriptionAction.SUBSCRIPTION_ACTION_SUBSCRIBE
                );

        return subscribe(MarketDataResponseType.TRADE, needNetworkSubscription, requestBuilder)
                .whenComplete((subscriptionResult, throwable) -> {
                    if (throwable != null) {
                        log.error("Ошибка при пакетной подписке на сделки для инструментов: {}", needNetworkSubscription, throwable);
                        return;
                    }
                    if (subscriptionResult == null) return;
                    var okFromNetwork = needNetworkSubscription.stream()
                            .filter(instr -> subscriptionResult.getSubscriptionStatusMap().entrySet().stream()
                                    .anyMatch(e -> e.getKey().sharesIdWith(instr) && e.getValue() == SubscriptionStatus.OK))
                            .collect(Collectors.toUnmodifiableSet());
                    // Объединяем уже активные и новые OK инструменты в один набор для делегата
                    var okInstruments = new java.util.HashSet<>(alreadySubscribed);
                    okInstruments.addAll(okFromNetwork);
                    if (!okInstruments.isEmpty()) {
                        registerTradeDelegate(okInstruments, onTradeListener);
                        registerOiDelegate(okInstruments, onOpenInterestListener);
                    }
                })
                .thenApply(networkResult -> {
                    if (alreadySubscribed.isEmpty() || networkResult == null) return networkResult;
                    var fullStatusMap = new HashMap<>(networkResult.getSubscriptionStatusMap());
                    for (Instrument subscribed : alreadySubscribed) {
                        fullStatusMap.put(subscribed, SubscriptionStatus.OK);
                    }
                    return new MarketDataSubscriptionResult(
                            networkResult.getSubscriptionAction(),
                            networkResult.getResponseType(),
                            fullStatusMap
                    );
                });
    }

    @Override
    public void unsubscribeTrades(
            Set<Instrument> instruments,
            boolean withOpenInterest,
            TradeSourceType tradeSourceType
    ) {
        super.unsubscribeTrades(instruments, withOpenInterest, tradeSourceType);
        if (instruments == null || instruments.isEmpty()) return;

        activeTradeInstruments.removeIf(active -> instruments.stream().anyMatch(active::sharesIdWith));
        activeOiInstruments.removeIf(active -> instruments.stream().anyMatch(active::sharesIdWith));

        if (activeTradeInstruments.isEmpty()) {
            List<OnNextListener<TradeWrapper>> tradeList = context.getOnTradeListeners();
            registeredTradeListeners.values().forEach(tradeList::remove);
            registeredTradeListeners.clear();
        }
        if (activeOiInstruments.isEmpty()) {
            List<OnNextListener<OpenInterestWrapper>> oiList = context.getOnOpenInterestListeners();
            registeredOiListeners.values().forEach(oiList::remove);
            registeredOiListeners.clear();
        }
    }

    /**
     * Регистрирует делегат сделок для пользовательского слушателя.
     * Если для данного слушателя делегат уже есть, он переиспользуется (идемпотентность).
     * Делегат динамически фильтрует входящие сделки по текущему {@code activeTradeInstruments}.
     *
     * @param instruments     набор инструментов, добавляемых к активным
     * @param userListener    пользовательский слушатель
     */
    private void registerTradeDelegate(Set<Instrument> instruments, OnNextListener<TradeWrapper> userListener) {
        boolean anyNew = false;
        for (Instrument instrument : instruments) {
            if (activeTradeInstruments.add(instrument)) anyNew = true;
        }
        if (!anyNew) return;

        OnNextListener<TradeWrapper> delegate = registeredTradeListeners.computeIfAbsent(
                userListener,
                ul -> trade -> {
                    Instrument tradeInstrument = InstrumentMapper.map(trade.getOriginal());
                    boolean active = activeTradeInstruments.stream().anyMatch(tradeInstrument::sharesIdWith);
                    if (active) ul.onNext(trade);
                }
        );
        addWrapperListener(context.getOnTradeListeners(), delegate);
    }

    /**
     * Регистрирует делегат открытого интереса для пользовательского слушателя.
     * Если для данного слушателя делегат уже есть, он переиспользуется (идемпотентность).
     * Делегат динамически фильтрует входящие события по текущему {@code activeOiInstruments}.
     *
     * @param instruments     набор инструментов, добавляемых к активным
     * @param userListener    пользовательский слушатель
     */
    private void registerOiDelegate(Set<Instrument> instruments, OnNextListener<OpenInterestWrapper> userListener) {
        boolean anyNew = false;
        for (Instrument instrument : instruments) {
            if (activeOiInstruments.add(instrument)) anyNew = true;
        }
        if (!anyNew) return;

        OnNextListener<OpenInterestWrapper> delegate = registeredOiListeners.computeIfAbsent(
                userListener,
                ul -> oi -> {
                    Instrument oiInstrument = InstrumentMapper.map(oi.getOriginal());
                    boolean active = activeOiInstruments.stream().anyMatch(oiInstrument::sharesIdWith);
                    if (active) ul.onNext(oi);
                }
        );
        addWrapperListener(context.getOnOpenInterestListeners(), delegate);
    }

    /**
     * Очищает все реестры делегатов и удаляет их из context.
     * Вызывается при остановке менеджера.
     */
    private void clearAllDelegates() {
        List<OnNextListener<TradeWrapper>> tradeList = context.getOnTradeListeners();
        registeredTradeListeners.values().forEach(tradeList::remove);
        registeredTradeListeners.clear();

        List<OnNextListener<OpenInterestWrapper>> oiList = context.getOnOpenInterestListeners();
        registeredOiListeners.values().forEach(oiList::remove);
        registeredOiListeners.clear();

        activeTradeInstruments.clear();
        activeOiInstruments.clear();
    }
}
