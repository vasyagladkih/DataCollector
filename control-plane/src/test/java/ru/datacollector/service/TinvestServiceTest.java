package ru.datacollector.service;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.datacollector.exception.ExchangeUnavailableException;
import ru.datacollector.exception.SymbolNotFoundException;
import ru.datacollector.mapper.InstrumentEntityMapper;
import ru.datacollector.repository.InstrumentRepository;
import ru.datacollector.repository.entity.InstrumentEntity;
import ru.tinkoff.piapi.contract.v1.Bond;
import ru.tinkoff.piapi.contract.v1.BondsResponse;
import ru.tinkoff.piapi.contract.v1.CurrenciesResponse;
import ru.tinkoff.piapi.contract.v1.Currency;
import ru.tinkoff.piapi.contract.v1.Etf;
import ru.tinkoff.piapi.contract.v1.EtfsResponse;
import ru.tinkoff.piapi.contract.v1.FindInstrumentResponse;
import ru.tinkoff.piapi.contract.v1.Future;
import ru.tinkoff.piapi.contract.v1.FuturesResponse;
import ru.tinkoff.piapi.contract.v1.InstrumentShort;
import ru.tinkoff.piapi.contract.v1.InstrumentsServiceGrpc;
import ru.tinkoff.piapi.contract.v1.Share;
import ru.tinkoff.piapi.contract.v1.SharesResponse;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TinvestServiceTest {

    @Mock
    private InstrumentsServiceGrpc.InstrumentsServiceBlockingStub instrumentsServiceBlockingStub;

    @Mock
    private InstrumentRepository repository;

    @Spy
    private InstrumentEntityMapper instrumentEntityMapper = new InstrumentEntityMapper();

    @InjectMocks
    private TinvestService tinvestService;

    private Share createShare() {
        return Share.newBuilder()
                .setUid("uid-share-1")
                .setTicker("SBER")
                .setClassCode("TQBR")
                .setName("Сбербанк")
                .setLot(10)
                .setCurrency("RUB")
                .setApiTradeAvailableFlag(true)
                .build();
    }

    private Bond createBond() {
        return Bond.newBuilder()
                .setUid("uid-bond-1")
                .setTicker("SU26238RMFS4")
                .setClassCode("TQOB")
                .setName("ОФЗ 26238")
                .setLot(1)
                .setCurrency("RUB")
                .setApiTradeAvailableFlag(true)
                .build();
    }

    private Future createFuture() {
        return Future.newBuilder()
                .setUid("uid-fut-1")
                .setTicker("SiZ4")
                .setClassCode("SPBFUT")
                .setName("Фьючерс Si")
                .setLot(1)
                .setCurrency("RUB")
                .setApiTradeAvailableFlag(true)
                .build();
    }

    private Currency createCurrency() {
        return Currency.newBuilder()
                .setUid("uid-cur-1")
                .setTicker("USDRUB")
                .setClassCode("CETS")
                .setName("Доллар США")
                .setLot(1000)
                .setCurrency("RUB")
                .setApiTradeAvailableFlag(true)
                .build();
    }

    private Etf createEtf() {
        return Etf.newBuilder()
                .setUid("uid-etf-1")
                .setTicker("TMOS")
                .setClassCode("TQTF")
                .setName("Тинькофф iMOEX")
                .setLot(1)
                .setCurrency("RUB")
                .setApiTradeAvailableFlag(true)
                .build();
    }

    private InstrumentShort createShort(String uid, String classCode, String ticker, boolean tradable) {
        return InstrumentShort.newBuilder()
                .setUid(uid)
                .setTicker(ticker)
                .setClassCode(classCode)
                .setInstrumentType("share")
                .setName("Тестовый инструмент")
                .setLot(10)
                .setApiTradeAvailableFlag(tradable)
                .build();
    }

    @Test
    @DisplayName("1. onStartup: если база пустая, выполняет синхронизацию всех категорий инструментов")
    void onStartup_whenDatabaseEmpty_syncsAllCategories() {
        when(repository.count()).thenReturn(0L);
        when(instrumentsServiceBlockingStub.shares(any())).thenReturn(
                SharesResponse.newBuilder().addInstruments(createShare()).build()
        );
        when(instrumentsServiceBlockingStub.bonds(any())).thenReturn(
                BondsResponse.newBuilder().addInstruments(createBond()).build()
        );
        when(instrumentsServiceBlockingStub.futures(any())).thenReturn(
                FuturesResponse.newBuilder().addInstruments(createFuture()).build()
        );
        when(instrumentsServiceBlockingStub.currencies(any())).thenReturn(
                CurrenciesResponse.newBuilder().addInstruments(createCurrency()).build()
        );
        when(instrumentsServiceBlockingStub.etfs(any())).thenReturn(
                EtfsResponse.newBuilder().addInstruments(createEtf()).build()
        );

        tinvestService.onStartup();

        verify(repository).count();
        verify(instrumentEntityMapper).toEntity(any(Share.class), any());
        verify(instrumentsServiceBlockingStub).shares(any());
        verify(instrumentsServiceBlockingStub).bonds(any());
        verify(instrumentsServiceBlockingStub).futures(any());
        verify(instrumentsServiceBlockingStub).currencies(any());
        verify(instrumentsServiceBlockingStub).etfs(any());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<InstrumentEntity>> captor = ArgumentCaptor.forClass(List.class);
        verify(repository, atLeastOnce()).upsertAll(captor.capture());

        List<InstrumentEntity> allUpserted = captor.getAllValues().stream()
                .flatMap(List::stream)
                .toList();

        assertThat(allUpserted)
                .extracting(InstrumentEntity::instrumentUid)
                .contains("uid-share-1", "uid-bond-1", "uid-fut-1", "uid-cur-1", "uid-etf-1");
    }

    @Test
    @DisplayName("1b. syncAllInstruments: пропускает элементы, которые маппятся в null или пустой instrumentUid")
    void syncAllInstruments_skipsNullOrBlankUidEntities() {
        Share validShare = createShare();
        Share invalidShare = Share.newBuilder().setUid("").setTicker("BAD").setClassCode("TQBR").build();
        when(instrumentsServiceBlockingStub.shares(any())).thenReturn(
                SharesResponse.newBuilder().addInstruments(validShare).addInstruments(invalidShare).build()
        );
        when(instrumentsServiceBlockingStub.bonds(any())).thenReturn(BondsResponse.getDefaultInstance());
        when(instrumentsServiceBlockingStub.futures(any())).thenReturn(FuturesResponse.getDefaultInstance());
        when(instrumentsServiceBlockingStub.currencies(any())).thenReturn(CurrenciesResponse.getDefaultInstance());
        when(instrumentsServiceBlockingStub.etfs(any())).thenReturn(EtfsResponse.getDefaultInstance());

        tinvestService.syncAllInstruments();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<InstrumentEntity>> captor = ArgumentCaptor.forClass(List.class);
        verify(repository).upsertAll(captor.capture());
        assertThat(captor.getValue()).extracting(InstrumentEntity::instrumentUid).containsExactly("uid-share-1");
    }

    @Test
    @DisplayName("2. onStartup: если база уже заполнена, пропускает синхронизацию инструментов")
    void onStartup_whenDatabaseNotEmpty_skipsSync() {
        when(repository.count()).thenReturn(100L);

        tinvestService.onStartup();

        verify(repository).count();
        verifyNoInteractions(instrumentsServiceBlockingStub);
        verify(repository, never()).upsertAll(any());
        verify(repository, never()).upsert(any());
    }

    @Test
    @DisplayName("3. resolve: если пара (classCode, ticker) найдена в локальной БД, возвращает сущность без вызова gRPC")
    void resolve_whenPairInDatabase_returnsWithoutGrpcCall() {
        InstrumentEntity dbEntity = new InstrumentEntity(
                "uid-sber", "SBER", "TQBR", "share", "Сбербанк", 10, "RUB", true, Instant.now()
        );
        when(repository.findByClassCodeAndTicker("TQBR", "SBER")).thenReturn(Optional.of(dbEntity));

        InstrumentEntity resolved = tinvestService.resolve("TQBR", "SBER");

        assertThat(resolved).isEqualTo(dbEntity);
        verify(repository).findByClassCodeAndTicker("TQBR", "SBER");
        verifyNoInteractions(instrumentsServiceBlockingStub);
    }

    @Test
    @DisplayName("4. resolve: если инструмент не торгуется через API, выбрасывает IllegalArgumentException")
    void resolve_whenInstrumentNotTradable_throwsIllegalArgumentException() {
        InstrumentEntity nonTradable = new InstrumentEntity(
                "uid-sber", "SBER", "TQBR", "share", "Сбербанк", 10, "RUB", false, Instant.now()
        );
        when(repository.findByClassCodeAndTicker("TQBR", "SBER")).thenReturn(Optional.of(nonTradable));

        assertThatThrownBy(() -> tinvestService.resolve("TQBR", "SBER"))
                .isInstanceOf(IllegalArgumentException.class);

        verify(repository).findByClassCodeAndTicker("TQBR", "SBER");
        verifyNoInteractions(instrumentsServiceBlockingStub);

        when(repository.findByClassCodeAndTicker("TQBR", "NOT_TRADABLE")).thenReturn(Optional.empty());
        when(instrumentsServiceBlockingStub.findInstrument(any())).thenReturn(
                FindInstrumentResponse.newBuilder()
                        .addInstruments(createShort("uid-nt", "TQBR", "NOT_TRADABLE", false))
                        .build()
        );

        assertThatThrownBy(() -> tinvestService.resolve("TQBR", "NOT_TRADABLE"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("5. resolve: если пары (classCode, ticker) нет в БД, находит через gRPC и сохраняет в БД")
    void resolve_whenNotInDatabase_callsFindInstrumentAndSaves() {
        when(repository.findByClassCodeAndTicker("TQBR", "SBER")).thenReturn(Optional.empty());
        InstrumentShort shortInst = createShort("uid-sber-new", "TQBR", "SBER", true);
        when(instrumentsServiceBlockingStub.findInstrument(any())).thenReturn(
                FindInstrumentResponse.newBuilder().addInstruments(shortInst).build()
        );

        InstrumentEntity resolved = tinvestService.resolve("TQBR", "SBER");

        assertThat(resolved).isNotNull();
        assertThat(resolved.instrumentUid()).isEqualTo("uid-sber-new");
        assertThat(resolved.classCode()).isEqualTo("TQBR");
        assertThat(resolved.ticker()).isEqualTo("SBER");
        assertThat(resolved.isTradable()).isTrue();

        ArgumentCaptor<InstrumentEntity> captor = ArgumentCaptor.forClass(InstrumentEntity.class);
        verify(repository).upsert(captor.capture());
        assertThat(captor.getValue().instrumentUid()).isEqualTo("uid-sber-new");
        assertThat(captor.getValue().classCode()).isEqualTo("TQBR");
        assertThat(captor.getValue().ticker()).isEqualTo("SBER");
    }

    @Test
    @DisplayName("6. resolve: если инструмента нет ни в БД, ни на бирже, выбрасывает SymbolNotFoundException")
    void resolve_whenNotInDatabaseAndNotInExchange_throwsSymbolNotFound() {
        when(repository.findByClassCodeAndTicker("TQBR", "UNKNOWN")).thenReturn(Optional.empty());
        when(instrumentsServiceBlockingStub.findInstrument(any())).thenReturn(
                FindInstrumentResponse.newBuilder().build()
        );

        assertThatThrownBy(() -> tinvestService.resolve("TQBR", "UNKNOWN"))
                .isInstanceOf(SymbolNotFoundException.class);

        verify(repository, never()).upsert(any());
    }

    @Test
    @DisplayName("7. resolve: при сетевой недоступности биржи выбрасывает ExchangeUnavailableException")
    void resolve_whenNotInDatabaseAndGrpcThrowsUnavailable_throwsExchangeUnavailableException() {
        when(repository.findByClassCodeAndTicker("TQBR", "SBER")).thenReturn(Optional.empty());
        when(instrumentsServiceBlockingStub.findInstrument(any())).thenThrow(
                new StatusRuntimeException(Status.UNAVAILABLE.withDescription("Service unavailable"))
        );

        assertThatThrownBy(() -> tinvestService.resolve("TQBR", "SBER"))
                .isInstanceOf(ExchangeUnavailableException.class);

        verify(repository, never()).upsert(any());
    }

    @Test
    @DisplayName("8. syncAllInstruments: при недоступности gRPC логирует ошибку и не падает с исключением")
    void syncAllInstruments_whenGrpcThrowsUnavailable_handlesGracefully() {
        when(instrumentsServiceBlockingStub.shares(any())).thenThrow(
                new StatusRuntimeException(Status.UNAVAILABLE.withDescription("Service unavailable"))
        );
        when(instrumentsServiceBlockingStub.bonds(any())).thenThrow(
                new StatusRuntimeException(Status.UNAVAILABLE.withDescription("Service unavailable"))
        );
        when(instrumentsServiceBlockingStub.futures(any())).thenThrow(
                new StatusRuntimeException(Status.UNAVAILABLE.withDescription("Service unavailable"))
        );
        when(instrumentsServiceBlockingStub.currencies(any())).thenThrow(
                new StatusRuntimeException(Status.UNAVAILABLE.withDescription("Service unavailable"))
        );
        when(instrumentsServiceBlockingStub.etfs(any())).thenThrow(
                new StatusRuntimeException(Status.UNAVAILABLE.withDescription("Service unavailable"))
        );

        assertThatCode(() -> tinvestService.syncAllInstruments()).doesNotThrowAnyException();

        verify(repository, never()).upsertAll(any());
    }

    @Test
    @DisplayName("9. syncAllInstruments: при сбое одной категории продолжает обработку остальных")
    void syncAllInstruments_whenSingleCategoryFails_processesOtherCategories() {
        when(instrumentsServiceBlockingStub.shares(any())).thenThrow(
                new StatusRuntimeException(Status.INTERNAL.withDescription("Internal error in shares"))
        );
        when(instrumentsServiceBlockingStub.bonds(any())).thenReturn(
                BondsResponse.newBuilder().addInstruments(createBond()).build()
        );
        when(instrumentsServiceBlockingStub.futures(any())).thenReturn(
                FuturesResponse.newBuilder().addInstruments(createFuture()).build()
        );
        when(instrumentsServiceBlockingStub.currencies(any())).thenReturn(
                CurrenciesResponse.newBuilder().addInstruments(createCurrency()).build()
        );
        when(instrumentsServiceBlockingStub.etfs(any())).thenReturn(
                EtfsResponse.newBuilder().addInstruments(createEtf()).build()
        );

        assertThatCode(() -> tinvestService.syncAllInstruments()).doesNotThrowAnyException();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<InstrumentEntity>> captor = ArgumentCaptor.forClass(List.class);
        verify(repository, atLeastOnce()).upsertAll(captor.capture());

        List<InstrumentEntity> saved = captor.getAllValues().stream()
                .flatMap(List::stream)
                .toList();

        assertThat(saved)
                .extracting(InstrumentEntity::instrumentUid)
                .contains("uid-bond-1", "uid-fut-1", "uid-cur-1", "uid-etf-1")
                .doesNotContain("uid-share-1");
    }

    @Test
    @DisplayName("10. resolve: различает одинаковый тикер в разных режимах торгов (TQCB vs TQOY и SPBFUT vs SPBXM)")
    void resolve_whenSameTickerInDifferentClassCodes_returnsRequestedMode() {
        InstrumentEntity rusalRub = new InstrumentEntity(
                "uid-rusal-rub", "RU000A105104", "TQCB", "bond", "РУСАЛ БО-05", 1, "rub", true, Instant.now()
        );
        InstrumentEntity rusalCny = new InstrumentEntity(
                "uid-rusal-cny", "RU000A105104", "TQOY", "bond", "РУСАЛ БО-05", 1, "cny", true, Instant.now()
        );
        InstrumentEntity appfFut = new InstrumentEntity(
                "uid-appf-fut", "APPF", "SPBFUT", "futures", "APPF AppLovin", 1, "rub", true, Instant.now()
        );
        InstrumentEntity appfShare = new InstrumentEntity(
                "uid-appf-share", "APPF", "SPBXM", "share", "Appfolio Inc", 1, "usd", true, Instant.now()
        );

        when(repository.findByClassCodeAndTicker("TQCB", "RU000A105104")).thenReturn(Optional.of(rusalRub));
        when(repository.findByClassCodeAndTicker("TQOY", "RU000A105104")).thenReturn(Optional.of(rusalCny));
        when(repository.findByClassCodeAndTicker("SPBFUT", "APPF")).thenReturn(Optional.of(appfFut));
        when(repository.findByClassCodeAndTicker("SPBXM", "APPF")).thenReturn(Optional.of(appfShare));

        assertThat(tinvestService.resolve("TQCB", "RU000A105104").instrumentUid()).isEqualTo("uid-rusal-rub");
        assertThat(tinvestService.resolve("TQOY", "RU000A105104").instrumentUid()).isEqualTo("uid-rusal-cny");
        assertThat(tinvestService.resolve("SPBFUT", "APPF").instrumentUid()).isEqualTo("uid-appf-fut");
        assertThat(tinvestService.resolve("SPBXM", "APPF").instrumentUid()).isEqualTo("uid-appf-share");
        verifyNoInteractions(instrumentsServiceBlockingStub);
    }

    @Test
    @DisplayName("11. resolve: регистронезависимо находит фьючерс со смешанным регистром и возвращает канонические поля")
    void resolve_whenMixedCaseTicker_searchesCaseInsensitivelyAndReturnsCanonicalEntity() {
        InstrumentEntity sim7 = new InstrumentEntity(
                "uid-sim7", "SiM7", "SPBFUT", "futures", "Si-6.27", 1, "rub", true, Instant.now()
        );
        when(repository.findByClassCodeAndTicker("spbfut", "sim7")).thenReturn(Optional.of(sim7));

        InstrumentEntity resolved = tinvestService.resolve("spbfut", "sim7");

        assertThat(resolved.classCode()).isEqualTo("SPBFUT");
        assertThat(resolved.ticker()).isEqualTo("SiM7");
        verify(repository).findByClassCodeAndTicker("spbfut", "sim7");
        verifyNoInteractions(instrumentsServiceBlockingStub);
    }

    @Test
    @DisplayName("12. resolve: в gRPC fallback игнорирует совпадение тикера с чужим classCode и выбирает точную пару")
    void resolve_whenFallbackGrpcReturnsSameTickerDifferentClassCode_filtersStrictlyByPair() {
        when(repository.findByClassCodeAndTicker("SPBFUT", "APPF")).thenReturn(Optional.empty());
        when(instrumentsServiceBlockingStub.findInstrument(any())).thenReturn(
                FindInstrumentResponse.newBuilder()
                        .addInstruments(createShort("uid-appf-spbxm", "SPBXM", "APPF", true))
                        .build()
        );

        assertThatThrownBy(() -> tinvestService.resolve("SPBFUT", "APPF"))
                .isInstanceOf(SymbolNotFoundException.class)
                .hasMessageContaining("SPBFUT:APPF");
        verify(repository, never()).upsert(any());

        when(instrumentsServiceBlockingStub.findInstrument(any())).thenReturn(
                FindInstrumentResponse.newBuilder()
                        .addInstruments(createShort("uid-appf-spbxm", "SPBXM", "APPF", true))
                        .addInstruments(createShort("uid-appf-fut", "SPBFUT", "APPF", true))
                        .build()
        );

        InstrumentEntity resolved = tinvestService.resolve("SPBFUT", "APPF");
        assertThat(resolved.instrumentUid()).isEqualTo("uid-appf-fut");
        assertThat(resolved.classCode()).isEqualTo("SPBFUT");
    }

    @Test
    @DisplayName("13. resolve: при пустых или null classCode / ticker выбрасывает IllegalArgumentException")
    void resolve_whenBlankClassCodeOrTicker_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> tinvestService.resolve(" ", "SBER")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> tinvestService.resolve(null, "SBER")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> tinvestService.resolve("TQBR", "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> tinvestService.resolve("TQBR", null)).isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(repository, instrumentsServiceBlockingStub);
    }
}
