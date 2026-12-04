package com.banking.frauddetectionservice.service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.banking.frauddetectionservice.client.AccountServiceClient;
import com.banking.frauddetectionservice.model.FraudCheckResult;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class FraudDetectionService {

    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";
    private final RedisTemplate<String, String> redisTemplate;

    @Value("${fraud.max.transactions.per.minute}")
    private int maxTransactionsPerMinute;

    @Value("${fraud.suspicious.amount.multiplier}")
    private int suspiciousAmountMultiplier;

    @Value("${fraud.max.balance.percentage}")
    private double maxBalancePercentage; // 10% of the balance

    public FraudDetectionService(AccountServiceClient accountServiceClient,
            KafkaTemplate<String, Object> kafkaTemplate,
            RedisTemplate<String, String> redisTemplate) {
        this.accountServiceClient = accountServiceClient;
        this.kafkaTemplate = kafkaTemplate;
        this.redisTemplate = redisTemplate;
    }

    public void checkTransaction(Map<String, Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("senderAccountNumber");
        BigDecimal amount = new BigDecimal(String.valueOf(payload.get("amount")));

        // Fetch real balance from account service
        BigDecimal senderBalance = accountServiceClient.getBalance(accountNumber);
        log.info("Checking transaction: {} account: {} amount: {} balance: {}", transactionId, accountNumber, amount,
                senderBalance);

        FraudCheckResult result = performFraudChecks(accountNumber, amount, senderBalance);

        if (result.isFraud()) {
            log.info("Suspicious transaction detected: account: {} reason: {} - requesting OTP verification",
                    accountNumber, result.getReason());

            Map<String, Object> verificationEvent = new HashMap<>();
            verificationEvent.put("transactionId", transactionId);
            verificationEvent.put("accountNumber", accountNumber);
            verificationEvent.put("reason", result.getReason());
            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC, transactionId, verificationEvent);
        } else {
            log.info("Transaction clean");

            Map<String, Object> transactionCleanEvent = new HashMap<>();
            transactionCleanEvent.put("transactionId", transactionId);
            transactionCleanEvent.put("isFraud", false);
            transactionCleanEvent.put("reason", null);
            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transactionId, transactionCleanEvent);
        }

    }

    private FraudCheckResult performFraudChecks(String accountNumber, BigDecimal amount, BigDecimal senderBalance) {
        // Velocity Check (user initiated 10 transactions in 60 seconds)

        if (isAmountSuspicious(accountNumber, amount, senderBalance)) {
            return new FraudCheckResult(true, "Amount exceeds balance");
        }

        // Amount check ( 3x or 5x more amount debited then average transaction amount
        // in last 30 days)

        if (isAmountUnusual(accountNumber, amount, senderBalance)) {
            return new FraudCheckResult(true, "Unusual transaction amount");
        }

        // balance check (if balance is less than 0 after transaction)
        if (senderBalance.compareTo(BigDecimal.ZERO) > 0 && isBalanceCheckFailed(accountNumber, senderBalance, amount)) {
            return new FraudCheckResult(true, "Balance check failed");
        }

        return new FraudCheckResult(false, null);
    }

    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount, BigDecimal senderBalance) {
        String key = "fraud:velocity:" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(key);
        if (count != null && count == 1) {
            redisTemplate.expire(key, maxTransactionsPerMinute, TimeUnit.MINUTES);
        }
        log.info("Velocity check - account: {} count: {}/{}", accountNumber, count, maxTransactionsPerMinute);
        return count != null && count > maxTransactionsPerMinute;
    }

    private boolean isAmountUnusual(String accountNumber, BigDecimal amount, BigDecimal senderBalance) {
        String avgKey = "fraud:avg_amount:" + accountNumber;
        String avgStr = redisTemplate.opsForValue().get(avgKey);

        if (avgStr == null) {
            redisTemplate.opsForValue().set(avgKey, amount.toString());
            return false;
        }

        BigDecimal avgAmount = new BigDecimal(avgStr);
        BigDecimal threshold = avgAmount.multiply(BigDecimal.valueOf(suspiciousAmountMultiplier));

        // Update running average
        BigDecimal newAvg = avgAmount.add(amount).divide(BigDecimal.valueOf(2));
        redisTemplate.opsForValue().set(avgKey, newAvg.toString());
        return amount.compareTo(threshold) > 0;
    }

    private boolean isBalanceCheckFailed(String accountNumber, BigDecimal senderBalance, BigDecimal amount) {
        BigDecimal maxAllowed = senderBalance.multiply(
                BigDecimal.valueOf(maxBalancePercentage));
        log.info("Balance check - account: {} balance: {} amount: {} maxAllowed: {}", accountNumber, senderBalance,
                amount, maxAllowed);
        return senderBalance.compareTo(maxAllowed) < 0;
    }

}