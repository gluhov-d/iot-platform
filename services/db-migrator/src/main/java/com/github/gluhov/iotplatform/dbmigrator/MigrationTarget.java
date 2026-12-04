package com.github.gluhov.iotplatform.dbmigrator;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Цель миграций: база, учётная запись и каталог миграций (classpath). Пароль не попадает в toString(): объект пишется в журнал.
 *
 * <p>Набор выбирает переменная {@code MIGRATION_SET}; без неё (или {@code devices}) — шарды реестра устройств,
 * {@code router-manager} — одна база команд роутеров (ADR-0026).
 */
public record MigrationTarget(String name, String url, String user, String password, String location,
                              Map<String, String> placeholders) {

    public MigrationTarget(String name, String url, String user, String password, String location) {
        this(name, url, user, password, location, Map.of());
    }

    public static final String DEVICES_LOCATION = "classpath:db/migration/devices";
    public static final String ROUTER_MANAGER_LOCATION = "classpath:db/migration/router-manager";

    /** Плейсхолдер Flyway в миграциях router-manager: имя роли приложения (ROUTER_MANAGER_DB_USER). */
    public static final String ROUTER_MANAGER_ROLE_PLACEHOLDER = "router_manager_role";

    private static final String ROUTER_MANAGER_SET = "router-manager";

    /**
     * Цели из окружения:
     * <pre>
     * MIGRATION_SET=router-manager                       необязательна; без неё или devices — шарды
     * DB_URL=jdbc:postgresql://postgres:5432/iot_commands  только для router-manager
     * DB_USER, DB_PASSWORD                               учётная запись миграций
     * ROUTER_MANAGER_DB_USER                             имя роли приложения; обязательна, подставляется в GRANT
     * </pre>
     * Шарды: см. {@link ShardTarget#fromEnvironment(Map)}.
     */
    public static List<MigrationTarget> fromEnvironment(Map<String, String> env) {
        String set = env.get("MIGRATION_SET");
        String normalized = set == null || set.isBlank() ? "devices" : set.strip().toLowerCase(Locale.ROOT);
        return switch (normalized) {
            case "devices" -> ShardTarget.fromEnvironment(env).stream()
                    .map(shard -> new MigrationTarget(shard.name(), shard.url(), shard.user(), shard.password(),
                            DEVICES_LOCATION))
                    .toList();
            case ROUTER_MANAGER_SET -> List.of(new MigrationTarget(ROUTER_MANAGER_SET,
                    require(env, "DB_URL"), require(env, "DB_USER"), require(env, "DB_PASSWORD"),
                    ROUTER_MANAGER_LOCATION,
                    Map.of(ROUTER_MANAGER_ROLE_PLACEHOLDER, require(env, "ROUTER_MANAGER_DB_USER"))));
            default -> throw new IllegalArgumentException("unknown MIGRATION_SET: " + set.strip());
        };
    }

    private static String require(Map<String, String> env, String name) {
        String value = env.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is not set");
        }
        return value;
    }

    @Override
    public String toString() {
        return name + " (" + url + ")";
    }
}
