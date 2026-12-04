package com.banking.transactionservice.service;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.repository.TransactionRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {

    private final TransactionRepository transactionRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;
    private final TransactionService transactionService;
    private static final long OTP_EXPIRY_MINUTES = 5;

    // Consume verification.required
    // generate otp and ask user to verify
    @KafkaListener(topics = "verification.required")
    public void consumerVerificationRequired(@Payload Map<String, Object> payload) {
        // Handle the verification required event

        try {
            String transactionId = (String) payload.get("transactionId");
            String accountNumber = (String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");

            log.info("Verification required - transactionId: {} accountNumber: {} reason: {}", transactionId,
                    accountNumber, reason);
            // Generate OTP and send to user for verification
            Transaction transaction = transactionRepository.findById(Long.parseLong(transactionId)).orElse(null);
            if (transaction == null) {
                log.warn("Transaction not found for transactionId: {}", transactionId);
                return;
            }
            if (transaction.getTransactionStatus() != TransactionStatus.PROCESSING) {
                log.warn("Transaction is not in processing status for transactionId: {}", transactionId);
                return;
            }
            String otp = String.format("%06d", new Random().nextInt(999999));
            String otpKey = "otp:" + transactionId;
            redisTemplate.opsForValue().set(otpKey, otp, OTP_EXPIRY_MINUTES, TimeUnit.MINUTES);

            transaction.setTransactionStatus(TransactionStatus.PENDING_VERIFICATION);
            transactionRepository.save(transaction);

            log.info("OTP Generated for transaction: {} expires in {} min", transactionId, OTP_EXPIRY_MINUTES);

            // notify user
            Map<String, Object> otpEvent = new HashMap<>();
            otpEvent.put("transactionId", transactionId);
            otpEvent.put("accountNumber", accountNumber);
            otpEvent.put("otp", otp);
            otpEvent.put("amount", payload.get("amount"));
            otpEvent.put("reason", reason);

            kafkaTemplate.send("transaction.otp.generated", transactionId, otpEvent);

        } catch (Exception e) {
            log.error("Error occurred while processing verification required event", e);
        }

    }

    @KafkaListener(topics = "fraud.check.clean")
    public void consumerFraudCheckCleanResult(
            @Payload Map<String, Object> payload) {

        try {
            String transactionId = (String) payload.get("transactionId");
            transactionService.processCleanResult(transactionId);
        } catch (Exception e) {
            log.error("Error processing fraud check result: {}", e.getMessage());
        }
    }

}