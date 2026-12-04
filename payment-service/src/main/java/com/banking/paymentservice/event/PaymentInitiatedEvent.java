package com.banking.paymentservice.event;

import java.math.BigDecimal;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class PaymentInitiatedEvent {

    private String PaymentId;
    private String senderAccountNumber;
    private String receiverAccountNumber;
    private String referenceNumber;
    private String description;
    private BigDecimal amount;

}
