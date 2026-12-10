package com.maslov.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;

@Component
@Slf4j
public class HttpExecutorRejectedExecutionHandler implements RejectedExecutionHandler {

    private final RejectedExecutionHandler fallbackHandler = new ThreadPoolExecutor.CallerRunsPolicy();

    @Override
    public void rejectedExecution(Runnable r, ThreadPoolExecutor executor) {
        boolean isShutdown = executor.isShutdown();
        int activeThreads = executor.getActiveCount();
        int poolSize = executor.getPoolSize();
        int queueSize = executor.getQueue().size();
        int maxPoolSize = executor.getMaximumPoolSize();

        if (isShutdown) {
            log.error("[HTTP-EXECUTOR] Rejected execution on SHUTDOWN: task={}, active={}, pool={}/{}, queue={}",
                    r.getClass().getSimpleName(), activeThreads, poolSize, maxPoolSize, queueSize);
            throw new RejectedExecutionException("HttpExecutor is shut down");
        }

        log.warn("[HTTP-EXECUTOR] REJECTED: all {} threads active + queue full ({}). " +
                        "Delegating to caller thread for backpressure. Task={}, active={}, pool={}/{}, queue={}",
                maxPoolSize, executor.getQueue().remainingCapacity(),
                r.getClass().getSimpleName(), activeThreads, poolSize, maxPoolSize, queueSize);

        fallbackHandler.rejectedExecution(r, executor);
    }
}
