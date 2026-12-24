package com.github.pakisan.fulfilment.messages.api.v1.dto;

import jakarta.annotation.Nonnull;

/**
 * Request to send a public message
 *
 * @param message Message text
 */
public record SendPublicMessageRequest(
        @Nonnull String message
) {
}