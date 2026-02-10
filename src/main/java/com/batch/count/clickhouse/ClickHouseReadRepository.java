package com.batch.count.clickhouse;

import com.batch.count.model.AggregatedCount;
import com.clickhouse.jdbc.ClickHouseDataSource;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;

@ApplicationScoped
public class ClickHouseReadRepository {

    private static final Logger LOG = Logger.getLogger(ClickHouseReadRepository.class);

    @ConfigProperty(name = "batch.clickhouse.jdbc-url")
    String jdbcUrl;

    @ConfigProperty(name = "batch.clickhouse.username", defaultValue = "default")
    String username;

    @ConfigProperty(name = "batch.clickhouse.password", defaultValue = "")
    String password;

    private DataSource dataSource;

    @PostConstruct
    void init() {
        try {
            Properties props = new Properties();
            props.setProperty("user", username);
            props.setProperty("password", password);
            this.dataSource = new ClickHouseDataSource(jdbcUrl, props);
            LOG.info("ClickHouse read connection initialized");
        } catch (SQLException e) {
            LOG.error("Failed to initialize ClickHouse read connection", e);
            throw new RuntimeException(e);
        }
    }

    public List<AggregatedCount> fetchAllAggregated() {
        String sql = """
            SELECT
                a_id,
                uniqMerge(b_id_distinct_state) AS distinct_b_count
            FROM event_aggregated
            GROUP BY a_id
            """;

        List<AggregatedCount> results = new ArrayList<>();

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next()) {
                results.add(new AggregatedCount(
                    rs.getString("a_id"),
                    rs.getLong("distinct_b_count")
                ));
            }

            LOG.debugf("Fetched %d aggregated counts from ClickHouse", results.size());
            return results;

        } catch (SQLException e) {
            LOG.error("Failed to fetch aggregated counts", e);
            throw new RuntimeException(e);
        }
    }

    public Optional<AggregatedCount> fetchByAId(String aId) {
        String sql = """
            SELECT
                a_id,
                uniqMerge(b_id_distinct_state) AS distinct_b_count
            FROM event_aggregated
            WHERE a_id = ?
            GROUP BY a_id
            """;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {

            ps.setString(1, aId);
            ResultSet rs = ps.executeQuery();

            if (rs.next()) {
                return Optional.of(new AggregatedCount(
                    rs.getString("a_id"),
                    rs.getLong("distinct_b_count")
                ));
            }
            return Optional.empty();

        } catch (SQLException e) {
            LOG.errorf(e, "Failed to fetch aggregated count for a_id: %s", aId);
            throw new RuntimeException(e);
        }
    }
}
