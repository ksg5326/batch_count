package com.batch.count.clickhouse;

import com.batch.count.model.FlattenedEvent;
import com.clickhouse.jdbc.ClickHouseDataSource;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Properties;

@ApplicationScoped
public class ClickHouseRepository {

    private static final Logger LOG = Logger.getLogger(ClickHouseRepository.class);

    @ConfigProperty(name = "batch.clickhouse.jdbc-url")
    String jdbcUrl;

    @ConfigProperty(name = "batch.clickhouse.username", defaultValue = "default")
    String username;

    @ConfigProperty(name = "batch.clickhouse.password", defaultValue = "")
    String password;

    @Inject
    MeterRegistry meterRegistry;

    private DataSource dataSource;
    private Counter insertCounter;
    private Counter insertErrorCounter;

    @PostConstruct
    void init() {
        try {
            Properties props = new Properties();
            props.setProperty("user", username);
            props.setProperty("password", password);
            this.dataSource = new ClickHouseDataSource(jdbcUrl, props);

            // Metrics
            insertCounter = meterRegistry.counter("clickhouse.insert.total");
            insertErrorCounter = meterRegistry.counter("clickhouse.insert.error");

            LOG.info("ClickHouse connection initialized: " + jdbcUrl);
        } catch (SQLException e) {
            LOG.error("Failed to initialize ClickHouse connection", e);
            throw new RuntimeException(e);
        }
    }

    public void batchInsert(List<FlattenedEvent> events) throws SQLException {
        if (events == null || events.isEmpty()) {
            return;
        }

        String sql = "INSERT INTO event_raw (a_id, b_id, event_time) VALUES (?, ?, ?)";

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {

            for (FlattenedEvent event : events) {
                ps.setString(1, event.aId());
                ps.setString(2, event.bId());
                ps.setTimestamp(3, Timestamp.from(event.eventTime()));
                ps.addBatch();
            }

            int[] results = ps.executeBatch();
            insertCounter.increment(results.length);
            LOG.debugf("Inserted %d rows to ClickHouse", results.length);

        } catch (SQLException e) {
            insertErrorCounter.increment();
            LOG.errorf(e, "Failed to batch insert %d events to ClickHouse", events.size());
            throw e;
        }
    }

    public boolean ping() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT 1")) {
            ps.executeQuery();
            return true;
        } catch (SQLException e) {
            LOG.warn("ClickHouse ping failed", e);
            return false;
        }
    }
}
