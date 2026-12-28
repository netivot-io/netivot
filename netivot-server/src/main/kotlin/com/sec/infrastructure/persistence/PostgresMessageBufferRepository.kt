package com.sec.infrastructure.persistence

import com.sec.domain.model.UuidV7
import com.sec.domain.port.BufferedMessage
import com.sec.domain.port.MessageBufferPort
import com.sec.infrastructure.security.SensitiveDataProtector
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID
import javax.sql.DataSource

class PostgresMessageBufferRepository(
    private val dataSource: DataSource,
    private val json: Json = Json { ignoreUnknownKeys = true },
    private val dataProtector: SensitiveDataProtector = SensitiveDataProtector()
) : MessageBufferPort {

    override suspend fun buffer(
        tenantId: String,
        correlationId: String,
        eventName: String,
        payload: JsonObject,
        idempotencyKey: String?,
        ttlMs: Long
    ): BufferedMessage = withContext(Dispatchers.IO) {
        val now = Instant.now()
        val expiresAt = now.plusMillis(ttlMs.coerceAtLeast(1_000L))
        val msg = BufferedMessage(
            id = UuidV7.generate(),
            tenantId = tenantId,
            correlationId = correlationId,
            eventName = eventName,
            payload = payload,
            idempotencyKey = idempotencyKey,
            expiresAt = expiresAt,
            createdAt = now
        )
        val protectedPayload = dataProtector.encryptForStorage(payload)
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO message_buffer (
                    id, tenant_id, correlation_id, event_name, payload_json, idempotency_key, expires_at, created_at
                )
                VALUES (?, ?, ?, ?, ?::jsonb, ?, ?, ?)
                ON CONFLICT (tenant_id, correlation_id, idempotency_key) WHERE idempotency_key IS NOT NULL
                DO NOTHING
                """.trimIndent()
            ).use { ps ->
                ps.setObject(1, msg.id)
                ps.setString(2, tenantId)
                ps.setString(3, correlationId)
                ps.setString(4, eventName)
                ps.setString(5, json.encodeToString(JsonObject.serializer(), protectedPayload))
                ps.setString(6, idempotencyKey)
                ps.setTimestamp(7, Timestamp.from(expiresAt))
                ps.setTimestamp(8, Timestamp.from(now))
                ps.executeUpdate()
            }
        }
        msg
    }

    override suspend fun consumeNext(
        tenantId: String,
        correlationId: String
    ): BufferedMessage? = withContext(Dispatchers.IO) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """
                UPDATE message_buffer
                SET consumed_at = NOW()
                WHERE id = (
                    SELECT id FROM message_buffer
                    WHERE tenant_id = ?
                      AND correlation_id = ?
                      AND consumed_at IS NULL
                      AND expires_at > NOW()
                    ORDER BY created_at ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                RETURNING id, tenant_id, correlation_id, event_name, payload_json::text AS payload_text, idempotency_key, expires_at, consumed_at, created_at
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, tenantId)
                ps.setString(2, correlationId)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) null
                    else BufferedMessage(
                        id = rs.getObject("id", UUID::class.java),
                        tenantId = rs.getString("tenant_id"),
                        correlationId = rs.getString("correlation_id"),
                        eventName = rs.getString("event_name"),
                        payload = dataProtector.unprotectFromStorage(rs.getString("payload_text") ?: "{}"),
                        idempotencyKey = rs.getString("idempotency_key"),
                        expiresAt = rs.getTimestamp("expires_at").toInstant(),
                        consumedAt = rs.getTimestamp("consumed_at")?.toInstant(),
                        createdAt = rs.getTimestamp("created_at").toInstant()
                    )
                }
            }
        }
    }

    override suspend fun purgeExpired(limit: Int): Int = withContext(Dispatchers.IO) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """
                DELETE FROM message_buffer
                WHERE id IN (
                    SELECT id FROM message_buffer
                    WHERE (consumed_at IS NOT NULL AND consumed_at < NOW() - INTERVAL '1 hour')
                       OR (consumed_at IS NULL AND expires_at <= NOW())
                    LIMIT ?
                )
                """.trimIndent()
            ).use { ps ->
                ps.setInt(1, limit.coerceIn(1, 5_000))
                ps.executeUpdate()
            }
        }
    }
}
