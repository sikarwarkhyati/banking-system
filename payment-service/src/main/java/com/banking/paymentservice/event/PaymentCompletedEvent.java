package com.banking.paymentservice.event;

import java.math.BigDecimal;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class PaymentCompletedEvent {
    private String PaymentId;
    private String senderAccountNumber;

    private String receiverAccountNumber;
    private BigDecimal amount;
    private String description;

}
