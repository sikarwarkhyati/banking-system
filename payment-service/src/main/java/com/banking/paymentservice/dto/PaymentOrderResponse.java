package com.banking.paymentservice.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class PaymentOrderResponse {

    private String PaymentId;
    private String senderAccountNumber;
    private String receiverAccountNumber;
    private String razorpayOrderId;
    private String razorpayPaymentId;
    private String amount;
    private String PaymentType;
    private String PaymentStatus;
    private String description;
    private String failureReason;
    private String referenceNumber;
    private String createdAt;
    private String completedAt;

}
