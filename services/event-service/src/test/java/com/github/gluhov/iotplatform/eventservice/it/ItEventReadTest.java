package com.github.gluhov.iotplatform.eventservice.it;

import com.clickhouse.jdbc.ClickHouseDataSource;
import org.junit.jupiter.api.*;
import org.testcontainers.clickhouse.ClickHouseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import java.sql.*;
import java.util.Properties;
import static org.assertj.core.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Testcontainers
class ItEventReadTest {
    @Container static final ClickHouseContainer CH = new ClickHouseContainer("clickhouse/clickhouse-server:26.2.19-alpine");
    static Connection connection;

    @BeforeAll static void schemaAndFixtures() throws Exception {
        var p = new Properties(); p.setProperty("user", CH.getUsername()); p.setProperty("password", CH.getPassword());
        connection = new ClickHouseDataSource(CH.getJdbcUrl(), p).getConnection();
        try (var s = connection.createStatement()) {
            s.execute("CREATE DATABASE IF NOT EXISTS iot_platform");
            s.execute("CREATE TABLE iot_platform.device_events (device_id String, event_id String, event_date Date, timestamp_ms Int64, event_type LowCardinality(String), ingested_at DateTime64(3, 'UTC'), device_snapshot String DEFAULT '', source_system String DEFAULT '', payload Nullable(String), device_name String DEFAULT '', os_name LowCardinality(String) DEFAULT '', os_version LowCardinality(String) DEFAULT '', firmware_version LowCardinality(String) DEFAULT '') ENGINE=ReplacingMergeTree(ingested_at) PARTITION BY event_date ORDER BY (device_id,event_date,timestamp_ms,event_id)");
            s.execute("INSERT INTO iot_platform.device_events (device_id,event_id,event_date,timestamp_ms,event_type,ingested_at) VALUES ('d1','dup','2026-12-01',1,'A','2026-12-01 00:00:00.001'),('d1','dup','2026-12-01',1,'A','2026-12-01 00:00:01.001'),('d1','same-time-b','2026-12-01',2,'B','2026-12-01 00:00:00.001'),('d2','dup','2026-12-01',1,'C','2026-12-01 00:00:00.001')");
            s.execute("INSERT INTO iot_platform.device_events (device_id,event_id,event_date,timestamp_ms,event_type,ingested_at) VALUES ('d1','same-time-a','2026-12-01',2,'C','2026-12-01 00:00:00.001')");
            s.execute("INSERT INTO iot_platform.device_events (device_id,event_id,event_date,timestamp_ms,event_type,ingested_at,payload) SELECT 'bulk',concat('bulk-',toString(number)),'2026-12-02',number,'B',toDateTime64('2026-12-02 00:00:00',3),repeat('x',4096) FROM numbers(2000)");
        }
    }
    @AfterAll static void close() throws Exception { if(connection!=null) connection.close(); }

    @Test void finalDeduplicatesAndKeepsTimestampTieRows() throws Exception {
        try(var s=connection.createStatement(); var r=s.executeQuery("SELECT event_id FROM iot_platform.device_events FINAL WHERE device_id='d1' AND event_date='2026-12-01' ORDER BY timestamp_ms DESC,event_id DESC")) {
            var ids=new java.util.ArrayList<String>(); while(r.next()) ids.add(r.getString(1));
            assertThat(ids).containsExactly("same-time-b","same-time-a","dup");
        }
    }
    @Test void distinctIdIsAmbiguousAcrossDeviceAndTimestamp() throws Exception {
        try(var s=connection.createStatement(); var r=s.executeQuery("SELECT count() FROM (SELECT DISTINCT device_id,event_date,timestamp_ms,event_id FROM iot_platform.device_events FINAL WHERE event_id='dup')")) { r.next(); assertThat(r.getLong(1)).isEqualTo(2); }
    }
    @Test void byteAndRowLimitsThrowRatherThanTruncate() throws Exception {
        for (String limit : java.util.List.of("max_bytes_to_read=1024", "max_rows_to_read=1")) {
            var failure = assertThrows(SQLException.class, () -> {
                try (var s = connection.createStatement(); var rows = s.executeQuery(
                        "SELECT payload FROM iot_platform.device_events FINAL WHERE device_id='bulk' SETTINGS "
                        + limit + ",read_overflow_mode='throw'")) {
                    while (rows.next()) rows.getString(1);
                }
            });
            assertThat((Throwable) failure).hasStackTraceContaining(limit.startsWith("max_bytes") ? "TOO_MANY_BYTES" : "TOO_MANY_ROWS");
        }
    }
    @Test void timeoutActuallyInterruptsLongRunningQuery() throws Exception {
        long start=System.nanoTime();
        assertThatThrownBy(() -> { try(var s=connection.createStatement(); var r=s.executeQuery("SELECT sleepEachRow(0.05) FROM numbers(100) SETTINGS max_block_size=1, max_execution_time=1, timeout_overflow_mode='throw'")) { while(r.next()) {} } }).isInstanceOf(SQLException.class).hasStackTraceContaining("TIMEOUT_EXCEEDED");
        assertThat((System.nanoTime()-start)/1_000_000_000.0).isLessThan(3.0);
    }
    @Test void massSelectionAndQueryLogExposeReadRows() throws Exception {
        long count;
        try(var s=connection.createStatement(); var r=s.executeQuery("SELECT count() FROM iot_platform.device_events FINAL WHERE device_id='bulk' SETTINGS max_execution_time=20")) { r.next(); count=r.getLong(1); }
        assertThat(count).isEqualTo(2000);
        try(var s=connection.createStatement()) { s.execute("SYSTEM FLUSH LOGS"); }
        try(var s=connection.createStatement(); var r=s.executeQuery("SELECT read_rows FROM system.query_log WHERE type='QueryFinish' AND query LIKE 'SELECT count() FROM iot_platform.device_events FINAL WHERE device_id=\\'bulk\\'%' ORDER BY event_time_microseconds DESC LIMIT 1")) { assertThat(r.next()).isTrue(); assertThat(r.getLong(1)).isGreaterThanOrEqualTo(2000); System.out.println("read_rows=" + r.getLong(1)); }
    }
}
