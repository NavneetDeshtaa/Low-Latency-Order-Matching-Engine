package com.matchstick.orderbook.gateway;

/**
 * Listener receiving FIX 4.2 Execution Reports ({@code 35=8}) emitted by {@link FixGateway}.
 */
@FunctionalInterface
public interface FixExecutionReportListener {

    FixExecutionReportListener NO_OP = report -> { };

    void onExecutionReport(String executionReport);
}
