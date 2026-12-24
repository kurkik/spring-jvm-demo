package com.github.pakisan.notifications.api.dto;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Notification
 *
 * @param id ID
 * @param title title of notification
 * @param message message of notification
 * @param createdAt creation date
 * @param read read status
 */
public record Notification(
        UUID id,
        String title,
        String message,
        LocalDateTime createdAt,
        boolean read
) {
}
