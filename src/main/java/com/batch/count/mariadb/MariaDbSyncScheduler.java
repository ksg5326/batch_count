package com.batch.count.mariadb;

import com.batch.count.clickhouse.ClickHouseReadRepository;
import com.batch.count.model.AggregatedCount;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.quarkus.scheduler.Scheduled;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.util.List;

@ApplicationScoped
public class MariaDbSyncScheduler {

    private static final Logger LOG = Logger.getLogger(MariaDbSyncScheduler.class);

    @ConfigProperty(name = "batch.mariadb.sync.batch-size", defaultValue = "1000")
    int batchSize;

    @Inject
    ClickHouseReadRepository clickHouseRepo;

    @Inject
    MariaDbRepository mariaDbRepo;

    @Inject
    MeterRegistry meterRegistry;

    private Counter syncCounter;
    private Counter syncErrorCounter;
    private Timer syncTimer;

    @PostConstruct
    void init() {
        syncCounter = meterRegistry.counter("mariadb.sync.total");
        syncErrorCounter = meterRegistry.counter("mariadb.sync.error");
        syncTimer = meterRegistry.timer("mariadb.sync.duration");
        LOG.infof("MariaDbSyncScheduler initialized: batchSize=%d", batchSize);
    }

    @Scheduled(cron = "{batch.mariadb.sync.cron}")
    public void syncAggregatedCounts() {
        LOG.info("Starting MariaDB sync...");

        syncTimer.record(() -> {
            try {
                // 1. ClickHouse에서 전체 집계 조회
                List<AggregatedCount> counts = clickHouseRepo.fetchAllAggregated();

                if (counts.isEmpty()) {
                    LOG.info("No aggregated counts to sync");
                    return;
                }

                LOG.infof("Fetched %d aggregated counts from ClickHouse", counts.size());

                // 2. Batch Upsert (1000건씩)
                int totalUpserted = 0;
                for (int i = 0; i < counts.size(); i += batchSize) {
                    List<AggregatedCount> batch = counts.subList(
                        i,
                        Math.min(i + batchSize, counts.size())
                    );
                    mariaDbRepo.batchUpsert(batch);
                    totalUpserted += batch.size();
                }

                syncCounter.increment();
                LOG.infof("MariaDB sync completed: %d a_ids updated", totalUpserted);

            } catch (Exception e) {
                syncErrorCounter.increment();
                LOG.error("MariaDB sync failed", e);
            }
        });
    }
}
