package ru.datacollector.repository;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jdbc.test.autoconfigure.DataJdbcTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import ru.datacollector.model.Status;
import ru.datacollector.repository.entity.SubscriptionEntity;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;

@DataJdbcTest
@Testcontainers
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class SubscriptionRepositoryIT {

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine");

    private static final String CLASS_CODE = "TQBR";
    private static final String CHANNEL = "trades";
    private static final String TICKER = "SBER";
    private static final String UID = "uid-sber-1";
    private static final String TICKER_2 = "GAZP";
    private static final String UID_2 = "uid-gazp-2";
    private static final String CONCURRENT_TICKER = "CONC";
    private static final String CONCURRENT_UID = "uid-concurrent";
    private static final String ERROR_MSG = "Old error message";

    @Autowired
    private SubscriptionRepository repository;

    private SubscriptionEntity createAndSave(String classCode, String channel, String ticker, String instrumentUid,
                                             Status status, String error, int refCount) {
        Instant past = Instant.now().minus(1, ChronoUnit.SECONDS).truncatedTo(ChronoUnit.MICROS);
        SubscriptionEntity entity = new SubscriptionEntity(
                null,
                classCode,
                channel,
                ticker,
                instrumentUid,
                status,
                error,
                past,
                past,
                refCount
        );
        return repository.save(entity);
    }

    // =========================================================================
    // Группа 1: Атомарный upsertAndIncrement
    // =========================================================================

    @Test
    @DisplayName("1. upsertAndIncrement: при первом обращении вставляет новую запись со статусом CONNECTING и ref_count = 1")
    void upsertAndIncrement_whenNewRecord_insertsConnectingWithRefCount1() {
        SubscriptionEntity entity = repository.upsertAndIncrement(CLASS_CODE, CHANNEL, TICKER, UID);

        assertThat(entity).isNotNull();
        assertThat(entity.id()).isNotNull();
        assertThat(entity.classCode()).isEqualTo(CLASS_CODE);
        assertThat(entity.channel()).isEqualTo(CHANNEL);
        assertThat(entity.ticker()).isEqualTo(TICKER);
        assertThat(entity.instrumentUid()).isEqualTo(UID);
        assertThat(entity.status()).isEqualTo(Status.CONNECTING);
        assertThat(entity.errorMessage()).isNull();
        assertThat(entity.refCount()).isEqualTo(1);
        assertThat(entity.createdAt()).isNotNull();
        assertThat(entity.updatedAt()).isNotNull();
    }

    @Test
    @DisplayName("2. upsertAndIncrement: для уже активной подписки инкрементирует ref_count и сохраняет статус ACTIVE")
    void upsertAndIncrement_whenExistingActive_incrementsRefCountAndKeepsActive() {
        SubscriptionEntity saved = createAndSave(CLASS_CODE, CHANNEL, TICKER_2, UID_2, Status.ACTIVE, null, 2);

        SubscriptionEntity updated = repository.upsertAndIncrement(CLASS_CODE, CHANNEL, TICKER_2, UID_2);

        assertThat(updated.id()).isEqualTo(saved.id());
        assertThat(updated.classCode()).isEqualTo(CLASS_CODE);
        assertThat(updated.channel()).isEqualTo(CHANNEL);
        assertThat(updated.ticker()).isEqualTo(TICKER_2);
        assertThat(updated.instrumentUid()).isEqualTo(UID_2);
        assertThat(updated.status()).isEqualTo(Status.ACTIVE);
        assertThat(updated.errorMessage()).isNull();
        assertThat(updated.refCount()).isEqualTo(3);
        assertThat(updated.createdAt()).isEqualTo(saved.createdAt());
        assertThat(updated.updatedAt()).isAfterOrEqualTo(saved.updatedAt());
    }

    @Test
    @DisplayName("3. upsertAndIncrement: для завершенной подписки (TERMINATED, ref_count = 0) сбрасывает в CONNECTING и ref_count = 1")
    void upsertAndIncrement_whenTerminated_resetsToConnectingAndClearsError() {
        String ticker = "TERM";
        String uid = "uid-term";
        SubscriptionEntity saved = createAndSave(CLASS_CODE, CHANNEL, ticker, uid, Status.TERMINATED, ERROR_MSG, 0);

        SubscriptionEntity updated = repository.upsertAndIncrement(CLASS_CODE, CHANNEL, ticker, uid);

        assertThat(updated.id()).isEqualTo(saved.id());
        assertThat(updated.classCode()).isEqualTo(CLASS_CODE);
        assertThat(updated.channel()).isEqualTo(CHANNEL);
        assertThat(updated.ticker()).isEqualTo(ticker);
        assertThat(updated.instrumentUid()).isEqualTo(uid);
        assertThat(updated.status()).isEqualTo(Status.CONNECTING);
        assertThat(updated.errorMessage()).isNull();
        assertThat(updated.refCount()).isEqualTo(1);
        assertThat(updated.createdAt()).isEqualTo(saved.createdAt());
        assertThat(updated.updatedAt()).isAfterOrEqualTo(saved.updatedAt());
    }

    @Test
    @DisplayName("3b. upsertAndIncrement: для подписки в статусе FAILED (ref_count = 1) сбрасывает в CONNECTING, очищает error_message и ref_count = 2")
    void upsertAndIncrement_whenFailed_resetsToConnectingClearsErrorAndIncrementsRef() {
        String ticker = "FAIL";
        String uid = "uid-fail";
        SubscriptionEntity saved = createAndSave(CLASS_CODE, CHANNEL, ticker, uid, Status.FAILED, ERROR_MSG, 1);

        SubscriptionEntity updated = repository.upsertAndIncrement(CLASS_CODE, CHANNEL, ticker, uid);

        assertThat(updated.id()).isEqualTo(saved.id());
        assertThat(updated.status()).isEqualTo(Status.CONNECTING);
        assertThat(updated.errorMessage()).isNull();
        assertThat(updated.refCount()).isEqualTo(2);
        assertThat(updated.createdAt()).isEqualTo(saved.createdAt());
        assertThat(updated.updatedAt()).isAfterOrEqualTo(saved.updatedAt());
    }

    @Test
    @DisplayName("4. upsertAndIncrement: при 10 конкурентных запросах атомарно обновляет ref_count до 10 без дубликатов")
    void upsertAndIncrement_concurrentAccess_preventsRaceConditionAndMaintainsExactCount()
            throws InterruptedException, ExecutionException, TimeoutException {
        int threadsCount = 10;
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch finishLatch = new CountDownLatch(threadsCount);
        List<Future<?>> futures = new ArrayList<>(threadsCount);
        try (ExecutorService executor = Executors.newFixedThreadPool(threadsCount)) {
            for (int i = 0; i < threadsCount; i++) {
                futures.add(executor.submit(() -> {
                    try {
                        startLatch.await();
                        repository.upsertAndIncrement(CLASS_CODE, CHANNEL, CONCURRENT_TICKER, CONCURRENT_UID);
                    } catch (InterruptedException _) {
                        Thread.currentThread().interrupt();
                    } finally {
                        finishLatch.countDown();
                    }
                }));
            }

            startLatch.countDown();
            boolean completed = finishLatch.await(10, TimeUnit.SECONDS);
            assertThat(completed).isTrue();
            for (Future<?> future : futures) {
                future.get(2, TimeUnit.SECONDS);
            }
        }

        List<SubscriptionEntity> results = repository.findAll(CLASS_CODE, CHANNEL, null);
        List<SubscriptionEntity> matched = results.stream()
                .filter(e -> CONCURRENT_UID.equals(e.instrumentUid()))
                .toList();

        assertThat(matched).hasSize(1);
        assertThat(matched.getFirst().refCount()).isEqualTo(threadsCount);
    }

    // =========================================================================
    // Группа 2: Выборка findPendingRecovery
    // =========================================================================

    @Test
    @DisplayName("5. findPendingRecovery: возвращает только подписки со статусом ACTIVE/CONNECTING и ref_count > 0")
    void findPendingRecovery_returnsActiveAndConnectingWithPositiveRefCountOnly() {
        SubscriptionEntity e1 = createAndSave(CLASS_CODE, CHANNEL, "SYM_1", "uid-1", Status.CONNECTING, null, 1);
        SubscriptionEntity e2 = createAndSave(CLASS_CODE, CHANNEL, "SYM_2", "uid-2", Status.ACTIVE, null, 2);
        createAndSave(CLASS_CODE, CHANNEL, "SYM_3", "uid-3", Status.CONNECTING, null, 0);
        createAndSave(CLASS_CODE, CHANNEL, "SYM_4", "uid-4", Status.FAILED, ERROR_MSG, 1);
        createAndSave(CLASS_CODE, CHANNEL, "SYM_5", "uid-5", Status.TERMINATED, null, 0);

        List<SubscriptionEntity> pending = repository.findPendingRecovery(List.of(Status.ACTIVE, Status.CONNECTING));

        assertThat(pending)
                .extracting(SubscriptionEntity::id)
                .containsExactlyInAnyOrder(e1.id(), e2.id());
    }

    // =========================================================================
    // Группа 3: Пессимистическая блокировка findByIdForUpdate
    // =========================================================================

    @Test
    @DisplayName("6. findByIdForUpdate: находит существующую запись по ID")
    void findByIdForUpdate_whenExists_returnsEntity() {
        SubscriptionEntity saved = createAndSave(CLASS_CODE, CHANNEL, "SYM_LOCK", "uid-lock", Status.ACTIVE, null, 1);

        Optional<SubscriptionEntity> found = repository.findByIdForUpdate(saved.id());

        assertThat(found).isPresent();
        SubscriptionEntity entity = found.get();
        assertThat(entity.id()).isEqualTo(saved.id());
        assertThat(entity.classCode()).isEqualTo(CLASS_CODE);
        assertThat(entity.channel()).isEqualTo(CHANNEL);
        assertThat(entity.ticker()).isEqualTo("SYM_LOCK");
        assertThat(entity.instrumentUid()).isEqualTo("uid-lock");
        assertThat(entity.status()).isEqualTo(Status.ACTIVE);
        assertThat(entity.errorMessage()).isNull();
        assertThat(entity.refCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("7. findByIdForUpdate: возвращает empty Optional при отсутствии записи")
    void findByIdForUpdate_whenNotExists_returnsEmpty() {
        Optional<SubscriptionEntity> found = repository.findByIdForUpdate(999_999L);

        assertThat(found).isEmpty();
    }

    // =========================================================================
    // Группа 4: Динамическая фильтрация findAll
    // =========================================================================

    @Test
    @DisplayName("8. findAll: корректно фильтрует при различных комбинациях null-параметров и без учета регистра classCode")
    void findAll_whenFiltersProvided_filtersCorrectly() {
        SubscriptionEntity tqbrTrades = createAndSave("TQBR", "trades", "SYM_A", "uid-a", Status.ACTIVE, null, 1);
        createAndSave("SPBXM", "trades", "SYM_B", "uid-b", Status.ACTIVE, null, 1);
        createAndSave("TQBR", "orderbook", "SYM_C", "uid-c", Status.CONNECTING, null, 1);

        List<SubscriptionEntity> all = repository.findAll(null, null, null);
        assertThat(all).extracting(SubscriptionEntity::id).contains(tqbrTrades.id());

        List<SubscriptionEntity> tqbrLowerCase = repository.findAll("tqbr", null, null);
        assertThat(tqbrLowerCase)
                .isNotEmpty()
                .allMatch(e -> "TQBR".equals(e.classCode()));

        List<SubscriptionEntity> matched = repository.findAll("TQBR", "trades", Status.ACTIVE);
        assertThat(matched)
                .extracting(SubscriptionEntity::id)
                .containsExactly(tqbrTrades.id());
    }
}
