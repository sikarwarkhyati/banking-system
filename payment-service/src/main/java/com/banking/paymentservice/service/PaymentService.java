package com.banking.paymentservice.service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.Payment.annotation.Paymental;

import com.banking.paymentservice.client.AccountServiceClient;
import com.banking.paymentservice.dto.PaymentResponse;
import com.banking.paymentservice.dto.TransferRequest;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.entity.PaymentStatus;
import com.banking.paymentservice.entity.PaymentType;
import com.banking.paymentservice.event.PaymentCompletedEvent;
import com.banking.paymentservice.event.PaymentInitiatedEvent;
import com.banking.paymentservice.repository.PaymentRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class paymentservice {

        private final PaymentRepository PaymentRepository;
        private final AccountServiceClient accountServiceClient;
        private final KafkaTemplate<String, Object> kafkaTemplate;
        private final RedisTemplate<String, String> redisTemplate;

        private static final String Payment_INITIATED_TOPIC = "Payment.initiated";
        private static final String Payment_COMPLETED_TOPIC = "Payment.completed";
        private static final String Payment_REFUNDED_TOPIC = "Payment.refunded";
        private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

        @Paymental
        public PaymentResponse transfer(TransferRequest request) {
                log.info("SAGA START - Transfer: {} -> {} amount: {}",
                                request.getSenderAccountNumber(),
                                request.getReceiverAccountNumber(),
                                request.getAmount());

                accountServiceClient.deductBalance(
                                request.getSenderAccountNumber(),
                                request.getAmount());

                Payment Payment = new Payment();
                Payment.setSenderAccountNumber(request.getSenderAccountNumber());
                Payment.setReceiverAccountNumber(request.getReceiverAccountNumber());
                Payment.setAmount(request.getAmount());
                Payment.setPaymentType(PaymentType.TRANSFER);
                Payment.setPaymentStatus(PaymentStatus.PROCESSING);
                Payment.setDescription(request.getDescription());
                Payment.setReferenceNumber(UUID.randomUUID().toString());

                Payment savedPayment = PaymentRepository.save(Payment);
                log.info("Payment saved with ID: {}", savedPayment.getId());

                PaymentInitiatedEvent event = new PaymentInitiatedEvent(
                                savedPayment.getId().toString(),
                                savedPayment.getSenderAccountNumber(),
                                savedPayment.getReceiverAccountNumber(),
                                savedPayment.getReferenceNumber(),
                                savedPayment.getDescription(),
                                savedPayment.getAmount());

                kafkaTemplate.send(Payment_INITIATED_TOPIC, savedPayment.getId().toString(), event);
                log.info("PaymentInitiatedEvent published to Kafka for Payment ID: {}",
                                savedPayment.getId());

                return mapToPaymentResponse(savedPayment);
        }

        public PaymentResponse getPayment(String PaymentId) {
                Payment Payment = PaymentRepository.findById(Long.parseLong(PaymentId))
                                .orElseThrow(() -> new RuntimeException(
                                                "Payment not found with ID: " + PaymentId));
                return mapToPaymentResponse(Payment);
        }

        public List<PaymentResponse> getPaymentHistory(String accountNumber) {
                List<Payment> Payments = PaymentRepository
                                .findBySenderAccountNumberOrReceiverAccountNumberOrderByCreatedAtDesc(accountNumber,
                                                accountNumber);
                return Payments.stream()
                                .map(this::mapToPaymentResponse)
                                .collect(Collectors.toList());
        }

        public PaymentResponse verifyOTP(String PaymentID, String otp) {
                log.info("OTP verification for the Payment: {}", PaymentID);

                Payment Payment = PaymentRepository.findById(Long.parseLong(PaymentID))
                                .orElseThrow(() -> new RuntimeException("Payment not found" + PaymentID));
                String otpKey = "otp:" + PaymentID;
                String storedOtp = redisTemplate.opsForValue().get(otpKey);

                if (storedOtp == null) {
                        log.warn("OTP expired for Payment: {}", PaymentID);
                        compensatePayment(Payment,
                                        "OTP expired and Payment cancelled and amount refunded.");
                        return mapToPaymentResponse(Payment);
                }

                if (!storedOtp.equals(otp)) {
                        log.warn("Wrong OTP - blocking account and refunding: {}", PaymentID);
                        redisTemplate.delete(otpKey);
                        blockAccountAndCompensate(Payment,
                                        "Wrong OTP entered - Payment cancelled," + "account blocked for security");

                        return mapToPaymentResponse(Payment);
                }

                // OTP correct - complete Payment
                log.info("OTP verification - completing Payment: {}", PaymentID);
                redisTemplate.delete(otpKey);
                completePayment(Payment);
                return mapToPaymentResponse(Payment);
        }

        private void blockAccountAndCompensate(Payment Payment, String reason) {

                Map<String, Object> fraudEvent = new HashMap<>();
                fraudEvent.put("PaymentId", Payment.getId());
                fraudEvent.put("accountNumber", Payment.getSenderAccountNumber());
                fraudEvent.put("reason", reason);

                kafkaTemplate.send(FRAUD_DETECTED_TOPIC, Payment.getSenderAccountNumber(), fraudEvent);
                log.warn("fraud.detected published - account: {} will be blocked, kindly contact your bank",
                                Payment.getSenderAccountNumber());

                // SAGA COMPENSATION
                compensatePayment(Payment, reason);

        }

        private void completePayment(Payment Payment) {
                Payment.setPaymentStatus(PaymentStatus.COMPLETED);
                Payment.setCompletedAt(LocalDateTime.now());
                PaymentRepository.save(Payment);

                PaymentCompletedEvent completedEvent = new PaymentCompletedEvent(
                                Payment.getId().toString(),
                                Payment.getSenderAccountNumber(),
                                Payment.getReceiverAccountNumber(),
                                Payment.getAmount(),
                                Payment.getDescription());

                kafkaTemplate.send(Payment_COMPLETED_TOPIC, Payment.getId().toString(), completedEvent);

                log.info("SAGA Completed - Payment {} completed", Payment.getId());

        }

        private void compensatePayment(Payment Payment, String reason) {
                log.warn("SAGA COMPENSATION - REFUNDING: {} Account: {}",
                                Payment.getSenderAccountNumber(),
                                Payment.getAmount());

                // Credit money back to sender synchronously
                accountServiceClient.creditBalance(Payment.getSenderAccountNumber(), Payment.getAmount());

                Payment.setPaymentStatus(PaymentStatus.FLAGGED);
                Payment.setFailureReason(
                                reason + "- SAGA Compensation executed, amount refunded at " + LocalDateTime.now());

                PaymentRepository.save(Payment);

                // PUBLISH refund event - notification service will alert the user
                Map<String, Object> refundEvent = new HashMap<>();
                refundEvent.put("PaymentId", Payment.getId());
                refundEvent.put("senderAccountNumber", Payment.getSenderAccountNumber());
                refundEvent.put("amount", Payment.getAmount());
                refundEvent.put("reason", reason);

                kafkaTemplate.send(Payment_REFUNDED_TOPIC, Payment.getId().toString(), refundEvent);

                log.info("SAGA COMPENSATION COMPLETE - {} refunded to {}", Payment.getAmount(),
                                Payment.getSenderAccountNumber());

        }

        public void processCleanResult(String PaymentId) {

                Payment Payment = PaymentRepository.findById(Long.parseLong(PaymentId))
                                .orElseThrow(() -> new RuntimeException("Payment not found" + PaymentId));
                if (Payment.getPaymentStatus() != PaymentStatus.PROCESSING) {
                        log.warn("Payment {} not PROCESSING - skipping", PaymentId);
                }

                completePayment(Payment);
        }

        private PaymentResponse mapToPaymentResponse(Payment Payment) {
                PaymentResponse response = new PaymentResponse();
                response.setPaymentId(Payment.getId().toString());
                response.setSenderAccountNumber(Payment.getSenderAccountNumber());
                response.setReceiverAccountNumber(Payment.getReceiverAccountNumber());
                response.setAmount(Payment.getAmount() != null ? Payment.getAmount().toString() : null);
                response.setPaymentType(
                                Payment.getPaymentType() != null ? Payment.getPaymentType().toString()
                                                : null);
                response.setPaymentStatus(Payment.getPaymentStatus() != null
                                ? Payment.getPaymentStatus().toString()
                                : null);
                response.setDescription(Payment.getDescription());
                response.setReferenceNumber(Payment.getReferenceNumber());
                response.setCreatedAt(
                                Payment.getCreatedAt() != null ? Payment.getCreatedAt().toString() : null);
                response.setCompletedAt(
                                Payment.getCompletedAt() != null ? Payment.getCompletedAt().toString() : null);
                return response;
        }

        public void handleWebhook(String payload, String signature) {
                // TODO Auto-generated method stub
                throw new UnsupportedOperationException("Unimplemented method 'handleWebhook'");
        }

}