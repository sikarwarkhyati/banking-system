package com.banking.notificationservice.service;

import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class NotificationService {

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumerOtpGenerated(@Payload Map<String, Object> payload) {

        try {
            String accountNumber = (String) payload.get("accountNumber");
            String otp = (String) payload.get("otp");
            String transactionId = (String) payload.get("transactionId");
            String amount = payload.get("amount").toString();
            String reason = (String) payload.get("reason");

            sendAlert(
                    accountNumber,
                    "TRANSACTION VERIFICATION REQUIRED",
                    String.format(
                            "Suspicious activity detected on your account." +
                                    "Reason : %s" +
                                    "A transaction of %s is pending verification." +
                                    "Your OTP is: %s valid for 5 minutes." +
                                    "If this wasn't you - ignore.",
                            reason, amount, otp));
        } catch (Exception e) {
            log.error("Error occurred while processing OTP generated message", e.getMessage());
        }
    }

    @KafkaListener(topics = "transaction.complete")
    public void consumeTransactionComplete(
            @Payload Map<String, Object> payload) {
        try {
            String senderAccount = payload.get("senderAccount").toString();
            String receiverAccount = payload.get("receiverAccount").toString();
            String amount = payload.get("amount").toString();

            // Debit alert
            sendAlert(senderAccount, "DEBIT ALERT",
                    String.format("%s debited from account %s",
                            amount, receiverAccount));
        } catch (Exception e) {
            log.error("Error occurred while processing transaction complete message", e.getMessage());

        }
    }

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String reason = payload.get("reason").toString();

            sendAlert(accountNumber, "FRAUD ALERT",
                    String.format("Suspicious activity detected on your account. Reason: %s", reason));
        } catch (Exception e) {
            log.error("Error occurred while processing fraud detected message", e.getMessage());
        }
    }

    @KafkaListener(topics = "transaction.refunded")
    public void consumeTransactionRefunded(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = payload.get("amount").toString();

            sendAlert(accountNumber, "TRANSACTION REFUNDED",
                    String.format("A transaction of %s has been refunded to your account.", amount));
        } catch (Exception e) {
            log.error("Error occurred while processing transaction refunded message", e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.completed")
    public void consumePaymentCompleted(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = payload.get("amount").toString();

            sendAlert(accountNumber, "PAYMENT COMPLETED",
                    String.format("Your payment of %s has been successfully completed.", amount));
        } catch (Exception e) {
            log.error("Error occurred while processing payment completed message", e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.failed")
    public void consumePaymentFailed(
            @Payload Map<String, Object> payload) {

        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = payload.get("amount").toString();
            String reason = payload.get("reason").toString();

            sendAlert(accountNumber, "PAYMENT FAILED",
                    String.format("Your payment of %s was failed due to %s.Please try again later.", amount, reason));

        } catch (Exception e) {
            log.error("Error occurred while processing payment failed message", e.getMessage());
        }
    }

    private void sendAlert(String accountNumber, String subject, String message) {

        log.info("Sending alert to account: {}, Subject: {}, Message: {}", accountNumber, subject, message);
        // Here you can implement the actual logic to send the alert, e.g., via email
        log.info("Account: {}, Subject: {}, Message: {}", accountNumber, subject, message);
        log.info("---------------------------------------------");
    }

}