package com.github.gluhov.iotplatform.dbmigrator;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MigrationTargetTest {

    @Test
    @DisplayName("MIGRATION_SET=router-manager then one target from DB_URL with router-manager migrations")
    void givenRouterManagerSet_whenFromEnvironment_thenSingleTargetWithRouterManagerLocation() {
        Map<String, String> env = Map.of(
                "MIGRATION_SET", "router-manager",
                "DB_URL", "jdbc:postgresql://postgres:5432/iot_commands",
                "DB_USER", "iot",
                "DB_PASSWORD", "p'a\"s#s",
                "ROUTER_MANAGER_DB_USER", "router_manager");

        List<MigrationTarget> targets = MigrationTarget.fromEnvironment(env);

        assertThat(targets).hasSize(1);
        MigrationTarget target = targets.getFirst();
        assertThat(target.url()).isEqualTo("jdbc:postgresql://postgres:5432/iot_commands");
        assertThat(target.user()).isEqualTo("iot");
        assertThat(target.password()).isEqualTo("p'a\"s#s");
        assertThat(target.location()).isEqualTo("classpath:db/migration/router-manager");
        assertThat(target.toString()).doesNotContain("p'a");
    }

    @Test
    @DisplayName("No MIGRATION_SET then shard targets with devices migrations, as before")
    void givenNoMigrationSet_whenFromEnvironment_thenShardsWithDevicesLocation() {
        Map<String, String> env = Map.of(
                "DB_SHARDS", "shard_0,shard_1",
                "DB_SHARD_0_URL", "jdbc:postgresql://pg0:5432/shard_0",
                "DB_SHARD_1_URL", "jdbc:postgresql://pg1:5432/shard_1",
                "DB_USER", "devices",
                "DB_PASSWORD", "secret");

        List<MigrationTarget> targets = MigrationTarget.fromEnvironment(env);

        assertThat(targets).extracting(MigrationTarget::name).containsExactly("shard_0", "shard_1");
        assertThat(targets).extracting(MigrationTarget::location)
                .containsOnly("classpath:db/migration/devices");
        assertThat(targets.get(1).url()).isEqualTo("jdbc:postgresql://pg1:5432/shard_1");
    }

    @Test
    @DisplayName("MIGRATION_SET=devices then the same shard targets as without the variable")
    void givenDevicesSet_whenFromEnvironment_thenShardsWithDevicesLocation() {
        Map<String, String> env = Map.of(
                "MIGRATION_SET", "devices",
                "DB_SHARDS", "shard_0",
                "DB_SHARD_0_URL", "jdbc:postgresql://pg0:5432/shard_0",
                "DB_USER", "devices",
                "DB_PASSWORD", "secret");

        List<MigrationTarget> targets = MigrationTarget.fromEnvironment(env);

        assertThat(targets).extracting(MigrationTarget::name).containsExactly("shard_0");
        assertThat(targets.getFirst().location()).isEqualTo("classpath:db/migration/devices");
    }

    @Test
    @DisplayName("MIGRATION_SET=router-manager without DB_URL then error names the missing variable")
    void givenRouterManagerSetWithoutUrl_whenFromEnvironment_thenError() {
        Map<String, String> env = Map.of(
                "MIGRATION_SET", "router-manager",
                "DB_USER", "iot",
                "DB_PASSWORD", "secret");

        assertThatThrownBy(() -> MigrationTarget.fromEnvironment(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("DB_URL is not set");
    }

    @Test
    @DisplayName("Unknown MIGRATION_SET then error names the value")
    void givenUnknownSet_whenFromEnvironment_thenError() {
        Map<String, String> env = Map.of("MIGRATION_SET", "orders", "DB_USER", "u", "DB_PASSWORD", "p");

        assertThatThrownBy(() -> MigrationTarget.fromEnvironment(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("unknown MIGRATION_SET: orders");
    }

    @Test
    @DisplayName("MIGRATION_SET=router-manager with ROUTER_MANAGER_DB_USER then placeholder router_manager_role holds the name as is")
    void givenRouterManagerSetWithRoleName_whenFromEnvironment_thenPlaceholderCarriesRoleName() {
        Map<String, String> env = Map.of(
                "MIGRATION_SET", "router-manager",
                "DB_URL", "jdbc:postgresql://postgres:5432/iot_commands",
                "DB_USER", "iot",
                "DB_PASSWORD", "secret",
                "ROUTER_MANAGER_DB_USER", "rm-Custom");

        MigrationTarget target = MigrationTarget.fromEnvironment(env).getFirst();

        assertThat(target.placeholders()).isEqualTo(Map.of("router_manager_role", "rm-Custom"));
    }

    @Test
    @DisplayName("MIGRATION_SET=router-manager without ROUTER_MANAGER_DB_USER then error names the missing variable")
    void givenRouterManagerSetWithoutRoleName_whenFromEnvironment_thenError() {
        Map<String, String> env = Map.of(
                "MIGRATION_SET", "router-manager",
                "DB_URL", "jdbc:postgresql://postgres:5432/iot_commands",
                "DB_USER", "iot",
                "DB_PASSWORD", "secret");

        assertThatThrownBy(() -> MigrationTarget.fromEnvironment(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("ROUTER_MANAGER_DB_USER is not set");
    }

    @Test
    @DisplayName("MIGRATION_SET=router-manager with blank ROUTER_MANAGER_DB_USER then error names the variable")
    void givenRouterManagerSetWithBlankRoleName_whenFromEnvironment_thenError() {
        Map<String, String> env = Map.of(
                "MIGRATION_SET", "router-manager",
                "DB_URL", "jdbc:postgresql://postgres:5432/iot_commands",
                "DB_USER", "iot",
                "DB_PASSWORD", "secret",
                "ROUTER_MANAGER_DB_USER", "   ");

        assertThatThrownBy(() -> MigrationTarget.fromEnvironment(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("ROUTER_MANAGER_DB_USER is not set");
    }

    @Test
    @DisplayName("Devices set then no placeholders: the device migrations take no role name")
    void givenDevicesSet_whenFromEnvironment_thenNoPlaceholders() {
        Map<String, String> env = Map.of(
                "MIGRATION_SET", "devices",
                "DB_SHARDS", "shard_0",
                "DB_SHARD_0_URL", "jdbc:postgresql://pg0:5432/shard_0",
                "DB_USER", "devices",
                "DB_PASSWORD", "secret");

        assertThat(MigrationTarget.fromEnvironment(env))
                .allSatisfy(target -> assertThat(target.placeholders()).isEmpty());
    }
}
