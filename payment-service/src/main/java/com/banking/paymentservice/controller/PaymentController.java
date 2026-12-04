package com.banking.paymentservice.controller;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.banking.paymentservice.dto.PaymentResponse;
import com.banking.paymentservice.dto.TransferRequest;
import com.banking.paymentservice.service.paymentservice;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@RestController
@RequestMapping("/api/v1/Payments")
@Slf4j
@RequiredArgsConstructor
public class PaymentController {

    private final paymentservice paymentservice;

    @PostMapping("/create-order")
    public ResponseEntity<PaymentOrderResponse> createPaymentOrder(@Valid @RequestBody PaymentOrderRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(paymentservice.createPaymentOrder(request));
    }

    public ResponseEntity<String> handleWebhook(@RequestBody String payload) {
        paymentservice.handleWebhook(payload);

        return ResponseEntity.ok("Webhook processed successfully");
    }

    @PostMapping("/transfer")
    public ResponseEntity<PaymentResponse> transfer(
            @Valid @RequestBody TransferRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(paymentservice.transfer(request));
    }

    @GetMapping("/{PaymentId}")
    public ResponseEntity<PaymentResponse> getPaymentById(@PathVariable String PaymentId) {
        return ResponseEntity.ok(paymentservice.getPayment(PaymentId));
    }

    @GetMapping("/account/{accountNumber}")
    public ResponseEntity<List<PaymentResponse>> getPaymentHistory(@PathVariable String accountNumber) {
        return ResponseEntity.ok(paymentservice.getPaymentHistory(accountNumber));
    }

    @PostMapping("/{PaymentId}/verify")
    public ResponseEntity<PaymentResponse> verifyOTP(@PathVariable String PaymentId, @RequestParam String otp) {
        log.info("OTP verification request - Payment: {}", PaymentId);

        return ResponseEntity.ok(paymentservice.verifyOTP(PaymentId, otp));

    }

}
