package com.banking.frauddetectionservice.client;

import java.math.BigDecimal;

public interface AccountServiceClient {

    BigDecimal getBalance(String accountNumber);

}
