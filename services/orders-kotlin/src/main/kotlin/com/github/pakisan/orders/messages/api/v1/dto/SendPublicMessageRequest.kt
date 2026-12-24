package com.github.pakisan.orders.messages.api.v1.dto

/**
 * Request to send a public message
 *
 * @property message Message text
 */
@NoArg
data class SendPublicMessageRequest(val message: String)
