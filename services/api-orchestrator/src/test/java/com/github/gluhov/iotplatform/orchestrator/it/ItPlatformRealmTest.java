package com.github.gluhov.iotplatform.orchestrator.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class ItPlatformRealmTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String ADMIN = "admin-" + UUID.randomUUID();
    private static final String ADMIN_PASSWORD = secret();
    private static final String BFF_SECRET = secret();
    private static final String INTERNAL_SECRET = secret();
    private static final String TOKEN = "/realms/iot-platform/protocol/openid-connect/token";
    private static final String BFF = "api-orchestrator-bff";
    private static final String INTERNAL = "api-orchestrator-internal";
    private static final String LEGACY = secret();
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    @Container static final GenericContainer<?> KEYCLOAK = new GenericContainer<>(DockerImageName.parse("quay.io/keycloak/keycloak:26.0.8"))
            .withEnv("KC_BOOTSTRAP_ADMIN_USERNAME", ADMIN).withEnv("KC_BOOTSTRAP_ADMIN_PASSWORD", ADMIN_PASSWORD)
            .withEnv("KEYCLOAK_ORCHESTRATOR_BFF_SECRET", BFF_SECRET)
            .withEnv("KEYCLOAK_ORCHESTRATOR_INTERNAL_SECRET", INTERNAL_SECRET)
            .withEnv("DEVICE_SERVICE_CONSUMER_SECRET", LEGACY).withEnv("DEVICE_SERVICE_READER_SECRET", LEGACY)
            .withEnv("ROUTER_MANAGER_CONSUMER_SECRET", LEGACY).withEnv("ROUTER_MANAGER_READER_SECRET", LEGACY)
            .withCommand("start-dev", "--import-realm")
            .withCopyToContainer(org.testcontainers.utility.MountableFile.forHostPath("../../infrastructure/config/keycloak/iot-platform-realm.json"), "/opt/keycloak/data/import/iot-platform-realm.json")
            .withExposedPorts(8080).waitingFor(Wait.forHttp("/realms/iot-platform/.well-known/openid-configuration").forStatusCode(200).withStartupTimeout(Duration.ofMinutes(3)));

    @Test void givenImportedRealm_whenCheckingClientsAndGrants_thenConfigurationIsRestricted() throws Exception {
        String base = "http://" + KEYCLOAK.getHost() + ":" + KEYCLOAK.getMappedPort(8080);
        String admin = post(base, "/realms/master/protocol/openid-connect/token", Map.of("grant_type","password","client_id","admin-cli","username",ADMIN,"password",ADMIN_PASSWORD)).path("access_token").asText();
        JsonNode realm = get(base, "/admin/realms/iot-platform", admin);
        assertTrue(realm.path("revokeRefreshToken").asBoolean());
        JsonNode clients = get(base, "/admin/realms/iot-platform/clients", admin);
        for (String id : new String[]{"device-service","device-service-consumer","device-service-reader","router-manager","router-manager-consumer","router-manager-reader","api-orchestrator-bff","api-orchestrator-internal"}) assertEquals(1, clients.findParents("clientId").stream().filter(n -> id.equals(n.path("clientId").asText())).count(), id);
        JsonNode bff = client(clients,"api-orchestrator-bff"), internal = client(clients,"api-orchestrator-internal");
        assertTrue(bff.path("directAccessGrantsEnabled").asBoolean());
        assertFalse(bff.path("serviceAccountsEnabled").asBoolean());
        assertEquals(0, realm.path("refreshTokenMaxReuse").asInt(-1));
        assertFalse(internal.path("directAccessGrantsEnabled").asBoolean()); assertTrue(internal.path("serviceAccountsEnabled").asBoolean());
        String user = "operator-" + UUID.randomUUID();
        String password = secret();
        var account = JSON.createObjectNode().put("username", user).put("enabled", true)
                .put("email", user + "@example.invalid").put("emailVerified", true).put("firstName", "Test").put("lastName", "Operator");
        account.putArray("credentials").addObject().put("type", "password").put("value", password).put("temporary", false);
        String users = "/admin/realms/iot-platform/users";
        assertEquals(201, create(base, users, admin, account));
        String id = get(base, users + "?username=" + user, admin).get(0).get("id").asText();
        var mappings = JSON.createArrayNode();
        for (var role : java.util.List.of("devices.read", "agents.update")) {
            mappings.add(get(base, "/admin/realms/iot-platform/roles/" + role, admin));
        }
        assertEquals(204, create(base, users + "/" + id + "/role-mappings/realm", admin, mappings));
        var browser = claims(post(base, TOKEN, Map.of("grant_type", "password", "client_id", BFF,
                "client_secret", BFF_SECRET, "username", user, "password", password, "scope", "openid")));
        assertEquals(BFF, browser.path("azp").asText());
        assertEquals(id, browser.path("sub").asText());
        assertTrue(values(browser.path("aud")).contains(BFF));
        assertTrue(browser.hasNonNull("sid"));
        assertTrue(values(browser.at("/realm_access/roles")).containsAll(java.util.List.of("devices.read", "agents.update")));
        var denied = post(base, TOKEN, Map.of("grant_type", "password", "client_id", INTERNAL,
                "client_secret", INTERNAL_SECRET, "username", user, "password", password));
        assertEquals("unauthorized_client", denied.path("error").asText());
        assertFalse(denied.has("access_token"));
    }

    @Test
    void givenScopedClient_whenIssuingTokens_thenOnlyTargetRolesAndAudienceArePresent() throws Exception {
        String base = "http://" + KEYCLOAK.getHost() + ":" + KEYCLOAK.getMappedPort(8080);
        var expected = Map.of("device-service", java.util.Set.of("devices.read", "devices.agent.read", "devices.agent.write"),
                "event-service", java.util.Set.of("events.read", "events.write"),
                "router-manager", java.util.Set.of("commands.read", "commands.write"));
        for (var entry : expected.entrySet()) {
            String target = entry.getKey();
            var jwt = claims(post(base, TOKEN, Map.of("grant_type", "client_credentials", "client_id", INTERNAL,
                    "client_secret", INTERNAL_SECRET, "scope", "access-" + target)));
            assertEquals(INTERNAL, jwt.path("azp").asText());
            assertTrue(jwt.hasNonNull("sub"));
            assertEquals(INTERNAL, jwt.path("client_id").asText());
            assertFalse(jwt.has("sid"));
            assertEquals(java.util.Set.of(target), values(jwt.path("aud")));
            assertEquals(1, jwt.path("resource_access").size());
            assertEquals(entry.getValue(), values(jwt.at("/resource_access/" + target + "/roles")));
        }
    }

    @Test
    void givenLegacyClients_whenRequestingToken_thenPreserveReadAndWritePermissions() throws Exception {
        String base = "http://" + KEYCLOAK.getHost() + ":" + KEYCLOAK.getMappedPort(8080);
        for (var target : Map.of("device-service", "devices", "router-manager", "commands").entrySet()) {
            for (String kind : java.util.List.of("reader", "consumer")) {
                String name = target.getKey() + "-" + kind;
                var jwt = claims(post(base, TOKEN, Map.of("grant_type", "client_credentials", "client_id", name,
                        "client_secret", LEGACY)));
                assertEquals(name, jwt.path("client_id").asText());
                assertTrue(values(jwt.path("aud")).contains(target.getKey()));
                var roles = values(jwt.at("/resource_access/" + target.getKey() + "/roles"));
                assertTrue(roles.contains(target.getValue() + ".read"));
                assertEquals(kind.equals("consumer"), roles.contains(target.getValue() + ".write"));
            }
        }
    }

    private static java.util.Set<String> values(JsonNode node) {
        if (node.isTextual()) return java.util.Set.of(node.asText());
        var result = new java.util.HashSet<String>();
        node.forEach(item -> result.add(item.asText()));
        return result;
    }

    private static JsonNode claims(JsonNode response) throws Exception {
        assertTrue(response.hasNonNull("access_token"), "Нет access token");
        return JSON.readTree(Base64.getUrlDecoder().decode(response.get("access_token").asText().split("\\.")[1]));
    }

    private static int create(String base, String path, String token, JsonNode body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + token).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body))).build();
        return HTTP.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }
    private static JsonNode client(JsonNode clients,String id) { for(JsonNode c:clients) if(id.equals(c.path("clientId").asText())) return c; fail(id); return null; }
    private static String secret(){byte[] b=new byte[32];new SecureRandom().nextBytes(b);return Base64.getUrlEncoder().withoutPadding().encodeToString(b);}
    private static JsonNode get(String base, String path, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + token).GET().build();
        var response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        return JSON.readTree(response.body());
    }

    private static JsonNode post(String base, String path, Map<String, String> fields) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form(fields))).build();
        return JSON.readTree(HTTP.send(request, HttpResponse.BodyHandlers.ofString()).body());
    }
    private static String form(Map<String,String> f){return f.entrySet().stream().map(e->URLEncoder.encode(e.getKey(),StandardCharsets.UTF_8)+"="+URLEncoder.encode(e.getValue(),StandardCharsets.UTF_8)).reduce((a,b)->a+"&"+b).orElse("");}
}
