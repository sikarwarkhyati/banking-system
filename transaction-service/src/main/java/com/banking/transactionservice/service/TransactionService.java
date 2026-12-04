package com.banking.transactionservice.service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.entity.TransactionType;
import com.banking.transactionservice.event.TransactionCompletedEvent;
import com.banking.transactionservice.event.TransactionInitiatedEvent;
import com.banking.transactionservice.repository.TransactionRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

        private final TransactionRepository transactionRepository;
        private final AccountServiceClient accountServiceClient;
        private final KafkaTemplate<String, Object> kafkaTemplate;
        private final RedisTemplate<String, String> redisTemplate;

        private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
        private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
        private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
        private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

        @Transactional
        public TransactionResponse transfer(TransferRequest request) {
                log.info("SAGA START - Transfer: {} -> {} amount: {}",
                                request.getSenderAccountNumber(),
                                request.getReceiverAccountNumber(),
                                request.getAmount());

                accountServiceClient.deductBalance(
                                request.getSenderAccountNumber(),
                                request.getAmount());

                Transaction transaction = new Transaction();
                transaction.setSenderAccountNumber(request.getSenderAccountNumber());
                transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
                transaction.setAmount(request.getAmount());
                transaction.setTransactionType(TransactionType.TRANSFER);
                transaction.setTransactionStatus(TransactionStatus.PROCESSING);
                transaction.setDescription(request.getDescription());
                transaction.setReferenceNumber(UUID.randomUUID().toString());

                Transaction savedTransaction = transactionRepository.save(transaction);
                log.info("Transaction saved with ID: {}", savedTransaction.getId());

                TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                                savedTransaction.getId().toString(),
                                savedTransaction.getSenderAccountNumber(),
                                savedTransaction.getReceiverAccountNumber(),
                                savedTransaction.getReferenceNumber(),
                                savedTransaction.getDescription(),
                                savedTransaction.getAmount());

                kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, savedTransaction.getId().toString(), event);
                log.info("TransactionInitiatedEvent published to Kafka for transaction ID: {}",
                                savedTransaction.getId());

                return mapToTransactionResponse(savedTransaction);
        }

        public TransactionResponse getTransaction(String transactionId) {
                Transaction transaction = transactionRepository.findById(Long.parseLong(transactionId))
                                .orElseThrow(() -> new RuntimeException(
                                                "Transaction not found with ID: " + transactionId));
                return mapToTransactionResponse(transaction);
        }

        public List<TransactionResponse> getTransactionHistory(String accountNumber) {
                List<Transaction> transactions = transactionRepository
                                .findBySenderAccountNumberOrReceiverAccountNumberOrderByCreatedAtDesc(accountNumber,
                                                accountNumber);
                return transactions.stream()
                                .map(this::mapToTransactionResponse)
                                .collect(Collectors.toList());
        }

        public TransactionResponse verifyOTP(String transactionID, String otp) {
                log.info("OTP verification for the transaction: {}", transactionID);

                Transaction transaction = transactionRepository.findById(Long.parseLong(transactionID))
                                .orElseThrow(() -> new RuntimeException("Transaction not found" + transactionID));
                String otpKey = "otp:" + transactionID;
                String storedOtp = redisTemplate.opsForValue().get(otpKey);

                if (storedOtp == null) {
                        log.warn("OTP expired for transaction: {}", transactionID);
                        compensateTransaction(transaction,
                                        "OTP expired and transaction cancelled and amount refunded.");
                        return mapToTransactionResponse(transaction);
                }

                if (!storedOtp.equals(otp)) {
                        log.warn("Wrong OTP - blocking account and refunding: {}", transactionID);
                        redisTemplate.delete(otpKey);
                        blockAccountAndCompensate(transaction,
                                        "Wrong OTP entered - transaction cancelled," + "account blocked for security");

                        return mapToTransactionResponse(transaction);
                }

                // OTP correct - complete transaction
                log.info("OTP verification - completing transaction: {}", transactionID);
                redisTemplate.delete(otpKey);
                completeTransaction(transaction);
                return mapToTransactionResponse(transaction);
        }

        private void blockAccountAndCompensate(Transaction transaction, String reason) {

                Map<String, Object> fraudEvent = new HashMap<>();
                fraudEvent.put("transactionId", transaction.getId());
                fraudEvent.put("accountNumber", transaction.getSenderAccountNumber());
                fraudEvent.put("reason", reason);

                kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getSenderAccountNumber(), fraudEvent);
                log.warn("fraud.detected published - account: {} will be blocked, kindly contact your bank",
                                transaction.getSenderAccountNumber());

                // SAGA COMPENSATION
                compensateTransaction(transaction, reason);

        }

        private void completeTransaction(Transaction transaction) {
                transaction.setTransactionStatus(TransactionStatus.COMPLETED);
                transaction.setCompletedAt(LocalDateTime.now());
                transactionRepository.save(transaction);

                TransactionCompletedEvent completedEvent = new TransactionCompletedEvent(
                                transaction.getId().toString(),
                                transaction.getSenderAccountNumber(),
                                transaction.getReceiverAccountNumber(),
                                transaction.getAmount(),
                                transaction.getDescription());

                kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId().toString(), completedEvent);

                log.info("SAGA Completed - transaction {} completed", transaction.getId());

        }

        private void compensateTransaction(Transaction transaction, String reason) {
                log.warn("SAGA COMPENSATION - REFUNDING: {} Account: {}",
                                transaction.getSenderAccountNumber(),
                                transaction.getAmount());

                // Credit money back to sender synchronously
                accountServiceClient.creditBalance(transaction.getSenderAccountNumber(), transaction.getAmount());

                transaction.setTransactionStatus(TransactionStatus.FLAGGED);
                transaction.setFailureReason(
                                reason + "- SAGA Compensation executed, amount refunded at " + LocalDateTime.now());

                transactionRepository.save(transaction);

                // PUBLISH refund event - notification service will alert the user
                Map<String, Object> refundEvent = new HashMap<>();
                refundEvent.put("transactionId", transaction.getId());
                refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
                refundEvent.put("amount", transaction.getAmount());
                refundEvent.put("reason", reason);

                kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getId().toString(), refundEvent);

                log.info("SAGA COMPENSATION COMPLETE - {} refunded to {}", transaction.getAmount(),
                                transaction.getSenderAccountNumber());

        }

        public void processCleanResult(String transactionId) {

                Transaction transaction = transactionRepository.findById(Long.parseLong(transactionId))
                                .orElseThrow(() -> new RuntimeException("Transaction not found" + transactionId));
                if (transaction.getTransactionStatus() != TransactionStatus.PROCESSING) {
                        log.warn("Transaction {} not PROCESSING - skipping", transactionId);
                }

                completeTransaction(transaction);
        }

        private TransactionResponse mapToTransactionResponse(Transaction transaction) {
                TransactionResponse response = new TransactionResponse();
                response.setTransactionId(transaction.getId().toString());
                response.setSenderAccountNumber(transaction.getSenderAccountNumber());
                response.setReceiverAccountNumber(transaction.getReceiverAccountNumber());
                response.setAmount(transaction.getAmount() != null ? transaction.getAmount().toString() : null);
                response.setTransactionType(
                                transaction.getTransactionType() != null ? transaction.getTransactionType().toString()
                                                : null);
                response.setTransactionStatus(transaction.getTransactionStatus() != null
                                ? transaction.getTransactionStatus().toString()
                                : null);
                response.setDescription(transaction.getDescription());
                response.setReferenceNumber(transaction.getReferenceNumber());
                response.setCreatedAt(
                                transaction.getCreatedAt() != null ? transaction.getCreatedAt().toString() : null);
                response.setCompletedAt(
                                transaction.getCompletedAt() != null ? transaction.getCompletedAt().toString() : null);
                return response;
        }

}