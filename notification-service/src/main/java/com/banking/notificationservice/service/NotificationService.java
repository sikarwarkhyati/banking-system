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

    private void sendAlert(String accountNumber, String subject, String message) {

    }

}