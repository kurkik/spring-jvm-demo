package com.github.pakisan.orders.api.dto

import java.time.LocalDateTime
import java.util.UUID

/**
 * Notification
 *
 * @property id ID
 * @property title title of notification
 * @property message message of notification
 * @property createdAt creation date
 * @property read read status
 */
data class Notification(
    val id: UUID,
    val title: String,
    val message: String,
    val createdAt: LocalDateTime,
    val read: Boolean,
)
