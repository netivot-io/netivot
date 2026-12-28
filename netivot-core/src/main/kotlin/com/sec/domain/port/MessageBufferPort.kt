package com.sec.domain.port

import com.sec.domain.model.UuidV7
import kotlinx.serialization.json.JsonObject
import java.time.Instant
import java.util.UUID

data class BufferedMessage(
    val id: UUID = UuidV7.generate(),
    val tenantId: String,
    val correlationId: String,
    val eventName: String,
    val payload: JsonObject,
    val idempotencyKey: String? = null,
    val expiresAt: Instant,
    val consumedAt: Instant? = null,
    val createdAt: Instant = Instant.now()
)

interface MessageBufferPort {
    suspend fun buffer(
        tenantId: String,
        correlationId: String,
        eventName: String,
        payload: JsonObject,
        idempotencyKey: String? = null,
        ttlMs: Long = 300_000L
    ): BufferedMessage

    suspend fun consumeNext(
        tenantId: String,
        correlationId: String
    ): BufferedMessage?

    suspend fun purgeExpired(limit: Int = 500): Int = 0
}
