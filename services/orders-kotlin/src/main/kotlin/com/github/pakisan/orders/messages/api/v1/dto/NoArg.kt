package com.github.pakisan.orders.messages.api.v1.dto

/**
 * The class gets a no-argument constructor at compile time (Kotlin's no-arg plugin). Pulsar's JSON schema needs it
 * for a class with a single property.
 */
@Target(AnnotationTarget.CLASS)
annotation class NoArg
