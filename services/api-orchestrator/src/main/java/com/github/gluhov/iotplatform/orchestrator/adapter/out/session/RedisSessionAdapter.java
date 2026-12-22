package com.github.gluhov.iotplatform.orchestrator.adapter.out.session;

import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Mono;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.List;

public final class RedisSessionAdapter {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final RedisScript<Long> CAS = RedisScript.of("""
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            local ttl = math.min(redis.call('PTTL', KEYS[1]), tonumber(ARGV[3]))
            if ttl <= 0 then return 0 end
            redis.call('SET', KEYS[1], ARGV[2], 'PX', ttl)
            return 1
            """, Long.class);
    private static final RedisScript<Long> DELETE_IF = RedisScript.of("if redis.call('GET',KEYS[1]) == ARGV[1] then return redis.call('DEL',KEYS[1]) end; return 0", Long.class);
    private final ReactiveStringRedisTemplate redis;
    private final SecretKeySpec secret;
    private final Duration timeout;

    public RedisSessionAdapter(ReactiveStringRedisTemplate redis, byte[] key, Duration timeout) {
        if (key == null || !(key.length == 16 || key.length == 24 || key.length == 32)) throw new IllegalArgumentException("AES key must be 16, 24 or 32 bytes");
        if (timeout == null || timeout.isNegative() || timeout.isZero()) throw new IllegalArgumentException("timeout must be positive");
        this.redis = redis; this.secret = new SecretKeySpec(key.clone(), "AES"); this.timeout = timeout;
    }
    public Mono<Boolean> create(String key, String value, Duration ttl) {
        return encrypt(key, value).flatMap(v -> redis.opsForValue().setIfAbsent(key, v, ttl)).timeout(timeout);
    }
    public Mono<String> read(String key) { return redis.opsForValue().get(key).flatMap(v -> decrypt(key, v)).timeout(timeout); }
    public Mono<Boolean> replace(String key, String expected, String value, Duration ttl) {
        return redis.opsForValue().get(key).flatMap(oldCipher -> decrypt(key, oldCipher).flatMap(old -> {
            if (!old.equals(expected)) return Mono.just(false);
            return encrypt(key, value).flatMap(next -> redis.execute(CAS, List.of(key), oldCipher, next,
                    Long.toString(ttl.toMillis())).single().map(n -> n == 1));
        })).defaultIfEmpty(false).timeout(timeout);
    }
    public Mono<String> revoke(String key) {
        return redis.opsForValue().getAndDelete(key).flatMap(v -> decrypt(key, v)).timeout(timeout);
    }
    public Mono<Boolean> acquire(String key, String leaseId, Duration ttl) { return create(key, leaseId, ttl); }
    public Mono<Void> release(String key, String leaseId) {
        return redis.opsForValue().get(key).flatMap(cipher -> decrypt(key, cipher).flatMap(value -> {
            if (!value.equals(leaseId)) return Mono.empty();
            return redis.execute(DELETE_IF, List.of(key), cipher).then();
        })).then().timeout(timeout);
    }
    private Mono<String> encrypt(String key, String value) {
        return Mono.fromCallable(() -> {
            byte[] iv = new byte[12]; RANDOM.nextBytes(iv);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding"); cipher.init(Cipher.ENCRYPT_MODE, secret, new GCMParameterSpec(128, iv));
            cipher.updateAAD(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            byte[] encrypted = cipher.doFinal(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            byte[] combined = new byte[iv.length + encrypted.length]; System.arraycopy(iv,0,combined,0,iv.length); System.arraycopy(encrypted,0,combined,iv.length,encrypted.length);
            return Base64.getEncoder().encodeToString(combined);
        });
    }
    private Mono<String> decrypt(String key, String encoded) {
        return Mono.fromCallable(() -> {
            byte[] all = Base64.getDecoder().decode(encoded); byte[] iv = java.util.Arrays.copyOfRange(all,0,12); byte[] body = java.util.Arrays.copyOfRange(all,12,all.length);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding"); cipher.init(Cipher.DECRYPT_MODE, secret, new GCMParameterSpec(128,iv));
            cipher.updateAAD(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return new String(cipher.doFinal(body), java.nio.charset.StandardCharsets.UTF_8);
        });
    }
}
