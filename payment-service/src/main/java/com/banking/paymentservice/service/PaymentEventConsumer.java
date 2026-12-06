package com.banking.paymentservice.service;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.entity.PaymentStatus;
import com.banking.paymentservice.repository.PaymentRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentEventConsumer {

    private final PaymentRepository PaymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;
    private final PaymentService paymentservice;
    private static final long OTP_EXPIRY_MINUTES = 5;

    // Consume verification.required
    // generate otp and ask user to verify
    @KafkaListener(topics = "verification.required")
    public void consumerVerificationRequired(@Payload Map<String, Object> payload) {
        // Handle the verification required event

        try {
            String PaymentId = (String) payload.get("PaymentId");
            String accountNumber = (String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");

            log.info("Verification required - PaymentId: {} accountNumber: {} reason: {}", PaymentId,
                    accountNumber, reason);
            // Generate OTP and send to user for verification
            Payment Payment = PaymentRepository.findById(Long.parseLong(PaymentId)).orElse(null);
            if (Payment == null) {
                log.warn("Payment not found for PaymentId: {}", PaymentId);
                return;
            }
            if (Payment.getPaymentStatus() != PaymentStatus.PROCESSING) {
                log.warn("Payment is not in processing status for PaymentId: {}", PaymentId);
                return;
            }
            String otp = String.format("%06d", new Random().nextInt(999999));
            String otpKey = "otp:" + PaymentId;
            redisTemplate.opsForValue().set(otpKey, otp, OTP_EXPIRY_MINUTES, TimeUnit.MINUTES);

            Payment.setPaymentStatus(PaymentStatus.PENDING_VERIFICATION);
            PaymentRepository.save(Payment);

            log.info("OTP Generated for Payment: {} expires in {} min", PaymentId, OTP_EXPIRY_MINUTES);

            // notify user
            Map<String, Object> otpEvent = new HashMap<>();
            otpEvent.put("PaymentId", PaymentId);
            otpEvent.put("accountNumber", accountNumber);
            otpEvent.put("otp", otp);
            otpEvent.put("amount", payload.get("amount"));
            otpEvent.put("reason", reason);

            kafkaTemplate.send("Payment.otp.generated", PaymentId, otpEvent);

        } catch (Exception e) {
            log.error("Error occurred while processing verification required event", e);
        }

    }

    @KafkaListener(topics = "fraud.check.clean")
    public void consumerFraudCheckCleanResult(
            @Payload Map<String, Object> payload) {

        try {
            String PaymentId = (String) payload.get("PaymentId");
            paymentservice.processCleanResult(PaymentId);
        } catch (Exception e) {
            log.error("Error processing fraud check result: {}", e.getMessage());
        }
    }

}