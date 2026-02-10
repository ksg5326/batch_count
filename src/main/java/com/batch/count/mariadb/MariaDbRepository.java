package com.batch.count.mariadb;

import com.batch.count.model.AggregatedCount;
import io.agroal.api.AgroalDataSource;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

@ApplicationScoped
public class MariaDbRepository {

    private static final Logger LOG = Logger.getLogger(MariaDbRepository.class);

    @Inject
    AgroalDataSource dataSource;

    @Inject
    MeterRegistry meterRegistry;

    private Counter upsertCounter;
    private Counter upsertErrorCounter;

    @PostConstruct
    void init() {
        upsertCounter = meterRegistry.counter("mariadb.upsert.total");
        upsertErrorCounter = meterRegistry.counter("mariadb.upsert.error");
        LOG.info("MariaDbRepository initialized");
    }

    public void batchUpsert(List<AggregatedCount> counts) throws SQLException {
        if (counts == null || counts.isEmpty()) {
            return;
        }

        String sql = """
            INSERT INTO batch_count_summary (a_id, distinct_b_count)
            VALUES (?, ?)
            ON DUPLICATE KEY UPDATE
                distinct_b_count = VALUES(distinct_b_count)
            """;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {

            for (AggregatedCount count : counts) {
                ps.setString(1, count.aId());
                ps.setLong(2, count.distinctBCount());
                ps.addBatch();
            }

            int[] results = ps.executeBatch();
            upsertCounter.increment(results.length);
            LOG.debugf("MariaDB batch upsert: %d rows affected", results.length);

        } catch (SQLException e) {
            upsertErrorCounter.increment();
            LOG.errorf(e, "Failed to batch upsert %d counts to MariaDB", counts.size());
            throw e;
        }
    }

    public void upsertSingle(AggregatedCount count) throws SQLException {
        String sql = """
            INSERT INTO batch_count_summary (a_id, distinct_b_count)
            VALUES (?, ?)
            ON DUPLICATE KEY UPDATE
                distinct_b_count = VALUES(distinct_b_count)
            """;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {

            ps.setString(1, count.aId());
            ps.setLong(2, count.distinctBCount());
            int affected = ps.executeUpdate();

            upsertCounter.increment();
            LOG.debugf("MariaDB single upsert: a_id=%s, count=%d, affected=%d",
                count.aId(), count.distinctBCount(), affected);

        } catch (SQLException e) {
            upsertErrorCounter.increment();
            LOG.errorf(e, "Failed to upsert single count: a_id=%s", count.aId());
            throw e;
        }
    }

    public boolean ping() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT 1")) {
            ps.executeQuery();
            return true;
        } catch (SQLException e) {
            LOG.warn("MariaDB ping failed", e);
            return false;
        }
    }
}
