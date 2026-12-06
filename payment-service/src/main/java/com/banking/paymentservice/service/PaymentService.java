package com.banking.paymentservice.service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Value;

import com.banking.paymentservice.client.AccountServiceClient;
import com.banking.paymentservice.dto.PaymentOrderRequest;
import com.banking.paymentservice.dto.PaymentOrderResponse;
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
public class PaymentService {

        @Value("${razorpay.keyId}")
        private String keyId;
        @Value("${razorpay.keySecret}")
        private String keySecret;
        private final PaymentRepository paymentRepository;
        private final AccountServiceClient accountServiceClient;
        private final KafkaTemplate<String, Object> kafkaTemplate;
        private final RedisTemplate<String, String> redisTemplate;

        private static final String Payment_INITIATED_TOPIC = "Payment.initiated";
        private static final String Payment_COMPLETED_TOPIC = "Payment.completed";
        private static final String Payment_REFUNDED_TOPIC = "Payment.refunded";
        private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

        public PaymentOrderResponse createPaymentOrder(PaymentOrderRequest request) {

                log.info("Creating payment order for account: {}", request.getAccountNumber());

                String razorpayOrderId = "order_" + UUID.randomUUID().toString().replace("-", "");

                // save payment details in the database
                Payment payment = new Payment();
                payment.setRazorpayOrderId(razorpayOrderId);
                payment.setSenderAccountNumber(request.getAccountNumber());
                payment.setAmount(request.getAmount());
                payment.setPaymentType(PaymentType.valueOf(request.getPaymentType().toUpperCase()));
                payment.setPaymentStatus(PaymentStatus.PENDING);
                payment.setCreatedAt(LocalDateTime.now());

                Payment savedPayment = paymentRepository.save(payment);

                return new PaymentOrderResponse(savedPayment.getId().toString(),
                                savedPayment.getSenderAccountNumber(),
                                null,
                                savedPayment.getRazorpayOrderId(),
                                null,
                                savedPayment.getAmount().toString(),
                                savedPayment.getPaymentType().name(),
                                savedPayment.getPaymentStatus().name(),
                                null,
                                null,
                                null,
                                savedPayment.getCreatedAt().toString(),
                                null);
        }

        public void handleWebhook(Map<String, Object> payload){
                log.info("Received Razorpay webhook: {}", payload.get("event"));
                String event = (String) payload.get("event");

                if("payment.captured".equals(event)){
                        handlePaymentSuccess(payload);
                }else if("payment.failed".equals(event)){
                        handlePaymentFailure(payload);
                }
        }

        public void handlePaymentSuccess(Map<String, Object> payload) {
                try {
                        Map<String, Object> paymentData = extractPaymentData(payload);
                        String orderId = (String) paymentData.get("order_id");
                        String PaymentId = (String) paymentData.get("id");

                        Payment payment = paymentRepository.findByRazorpayOrderId(orderId)
                                        .orElseThrow(() -> new RuntimeException("Payment not found"));

                        payment.setRazorpayPaymentId(PaymentId);
                        payment.setPaymentStatus(PaymentStatus.COMPLETED);
                        paymentRepository.save(payment);

                        // Publish payment completed event to Kafka
                        Map<String, Object> event = new HashMap<>();
                        event.put("PaymentId", payment.getId());
                        event.put("accountNumber", payment.getSenderAccountNumber());
                        event.put("amount", payment.getAmount());
                        event.put("RazorpayOrderId", payment.getRazorpayOrderId());
                        event.put("completedAt", LocalDateTime.now().toString());
                        kafkaTemplate.send(Payment_COMPLETED_TOPIC, event);
                        log.info("Payment completed: {}", payment.getId());
                } catch (Exception e) {
                        log.error("Error handling payment success webhook: {}", e.getMessage());
                }
        }

        public void handlePaymentFailure(Map<String, Object> payload) {
                try {
                        Map<String, Object> paymentData = extractPaymentData(payload);
                        String orderId = (String) paymentData.get("order_id");
                        String failureReason = (String) paymentData.get("error_reason");

                        Payment payment = paymentRepository.findByRazorpayOrderId(orderId)
                                        .orElseThrow(() -> new RuntimeException("Payment not found"));

                        payment.setPaymentStatus(PaymentStatus.FAILED);
                        payment.setFailureReason(failureReason);
                        paymentRepository.save(payment);

                        log.info("Payment failed: {}, Reason: {}", payment.getId(), failureReason);
                } catch (Exception e) {
                        log.error("Error handling payment failure webhook: {}", e.getMessage());
                }
        }

        private Map<String, Object> extractPaymentData(Map<String, Object> payload) {
                Map<String, Object> entity = (Map<String, Object>) payload.get("payload");
                Map<String, Object> paymentWrapper = (Map<String, Object>) entity.get("payment");
                return (Map<String, Object>) paymentWrapper.get("entity");
        }

        public void processCleanResult(String paymentId) {
                log.info("Processing clean fraud result for payment: {}", paymentId);
        }

}
