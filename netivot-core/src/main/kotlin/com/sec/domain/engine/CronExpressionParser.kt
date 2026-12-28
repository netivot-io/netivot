package com.sec.domain.engine

import com.sec.domain.model.WorkflowValidationException
import java.time.Instant
import java.time.ZoneId
import java.time.ZonedDateTime
import java.time.temporal.ChronoUnit

/**
 * Pure-Kotlin 5-field Cron expression parser (minute hour day-of-month month day-of-week).
 * Supports wildcards, step intervals, ranges, and comma-separated lists.
 */
class CronExpressionParser(
    val expression: String
) {
    private val minutes: Set<Int>
    private val hours: Set<Int>
    private val daysOfMonth: Set<Int>
    private val months: Set<Int>
    private val daysOfWeek: Set<Int> // 0..6 (Sunday=0, Monday=1..Saturday=6)

    init {
        val parts = expression.trim().split(Regex("\\s+"))
        if (parts.size != 5) {
            throw WorkflowValidationException(
                "Invalid cron expression '$expression': expected 5 fields (min hour dom month dow)"
            )
        }
        minutes = parseField(parts[0], 0, 59, "minute")
        hours = parseField(parts[1], 0, 23, "hour")
        daysOfMonth = parseField(parts[2], 1, 31, "day-of-month")
        months = parseField(parts[3], 1, 12, "month")
        daysOfWeek = parseField(parts[4], 0, 7, "day-of-week")
            .map { if (it == 7) 0 else it }
            .toSet()
    }

    fun nextRunAfter(after: Instant, timezone: String = "UTC"): Instant {
        val zone = runCatching { ZoneId.of(timezone) }.getOrElse {
            throw WorkflowValidationException("Invalid timezone '$timezone'")
        }
        var candidate: ZonedDateTime = ZonedDateTime.ofInstant(after, zone)
            .truncatedTo(ChronoUnit.MINUTES)
            .plusMinutes(1)

        // Bound search to 4 years (~2.1M minutes, jumping by day/hour when possible)
        val maxEnd = candidate.plusYears(4)
        while (candidate.isBefore(maxEnd)) {
            if (candidate.monthValue !in months) {
                candidate = candidate.plusMonths(1).withDayOfMonth(1).withHour(0).withMinute(0)
                continue
            }
            val dow = candidate.dayOfWeek.value % 7 // Sunday=0
            if (candidate.dayOfMonth !in daysOfMonth || dow !in daysOfWeek) {
                candidate = candidate.plusDays(1).withHour(0).withMinute(0)
                continue
            }
            if (candidate.hour !in hours) {
                candidate = candidate.plusHours(1).withMinute(0)
                continue
            }
            if (candidate.minute !in minutes) {
                candidate = candidate.plusMinutes(1)
                continue
            }
            return candidate.toInstant()
        }
        throw WorkflowValidationException("Cron expression '$expression' has no occurrence within 4 years")
    }

    private fun parseField(token: String, min: Int, max: Int, label: String): Set<Int> {
        val result = linkedSetOf<Int>()
        for (segment in token.split(",")) {
            val trimmed = segment.trim()
            if (trimmed.isEmpty()) {
                throw WorkflowValidationException("Empty segment in cron $label field '$token'")
            }
            val slashParts = trimmed.split("/")
            if (slashParts.size > 2) {
                throw WorkflowValidationException("Invalid step syntax '$trimmed' in cron $label")
            }
            val step = if (slashParts.size == 2) {
                slashParts[1].toIntOrNull()?.takeIf { it > 0 }
                    ?: throw WorkflowValidationException("Invalid step '${slashParts[1]}' in cron $label")
            } else {
                1
            }

            val rangePart = slashParts[0]
            val (start, end) = when {
                rangePart == "*" -> min to max
                rangePart.contains("-") -> {
                    val bounds = rangePart.split("-")
                    if (bounds.size != 2) {
                        throw WorkflowValidationException("Invalid range '$rangePart' in cron $label")
                    }
                    val a = bounds[0].toIntOrNull()
                    val b = bounds[1].toIntOrNull()
                    if (a == null || b == null || a < min || b > max || a > b) {
                        throw WorkflowValidationException("Out-of-bounds range '$rangePart' in cron $label ($min..$max)")
                    }
                    a to b
                }
                else -> {
                    val v = rangePart.toIntOrNull()
                    if (v == null || v < min || v > max) {
                        throw WorkflowValidationException("Invalid value '$rangePart' in cron $label ($min..$max)")
                    }
                    if (slashParts.size == 2) v to max else v to v
                }
            }

            var v = start
            while (v <= end) {
                result.add(v)
                v += step
            }
        }
        return result
    }
}
