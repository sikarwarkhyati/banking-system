package com.banking.paymentservice.entity;

/**
 * PaymentStatus lifecycle
 * pending -> processing -> completed (clean flow)
 * pending -> processing -> pending verification(suspicious flow) -> user
 * verified(otp/call) - >completed/flag(SAGA refund flow)
 * 
 */
public enum PaymentStatus {

    PENDING,
    COMPLETED,
    FAILED,
    FLAGGED,
    PROCESSING,
    PENDING_VERIFICATION,
}
