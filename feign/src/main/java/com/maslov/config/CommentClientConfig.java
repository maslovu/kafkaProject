package com.maslov.config;

import feign.Client;
import feign.Logger;
import feign.codec.ErrorDecoder;
import lombok.extern.slf4j.Slf4j;
import okhttp3.ConnectionPool;
import okhttp3.OkHttpClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

@Configuration
@Slf4j
public class CommentClientConfig {

    private final HttpExecutorRejectedExecutionHandler rejectedExecutionHandler;

    public CommentClientConfig(HttpExecutorRejectedExecutionHandler rejectedExecutionHandler) {
        this.rejectedExecutionHandler = rejectedExecutionHandler;
    }

    // 1. Логирование (для дебага в K8s)
    @Bean
    Logger.Level feignLoggerLevel() {
        return Logger.Level.BASIC;
    }

    // 2. Обработка ошибок (Самый важный пункт)
    @Bean
    public ErrorDecoder errorDecoder() {
        return new ErrorDecoder.Default() {
            @Override
            public Exception decode(String methodKey, feign.Response response) {
                // 1. Получаем базовое исключение Feign для этого статуса
                feign.FeignException exception = feign.FeignException.errorStatus(methodKey, response);

                // 2. Если сервер вернул 5xx или 408 (Таймаут) — это восстановимая ошибка
                if (response.status() >= 500 || response.status() == 408) {
                    log.warn("Feign встретил ошибку {}. Запускаем RetryableException...", response.status());

                    // Обертываем ошибку в RetryableException. Только она триггерит Feign Retryer!
                    return new feign.RetryableException(
                            response.status(),
                            exception.getMessage(),
                            response.request().httpMethod(),
                            (Long) null, // Смещение по времени выполнения ретрая (null — использовать дефолт)
                            response.request()
                    );
                }

                // 3. Для любых 4xx ошибок (включая 400 Bad Request) — возвращаем обычное исключение.
                // Feign НЕ будет делать для него ретраи, и метод сразу уйдет в блок catch нашего сервиса
                return exception;
            }
        };
    }

    // 3. Таймауты (Критично для стабильности подов в K8s)
    @Bean
    public Client client() {
        // Жёсткие таймауты: 1s connect, 2s read.
        // ConnectionPool: 5 max idle, 5min keepalive — не утекают.
        OkHttpClient okHttpClient = new OkHttpClient.Builder()
                .connectTimeout(1, TimeUnit.SECONDS)
                .readTimeout(2, TimeUnit.SECONDS)
                .connectionPool(new ConnectionPool(5, 5, TimeUnit.MINUTES))
                .build();
        return new feign.okhttp.OkHttpClient(okHttpClient);
    }

    @Bean("httpExecutor")
    public Executor httpExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(5);
        executor.setMaxPoolSize(20);
        executor.setQueueCapacity(100);
        executor.setThreadNamePrefix("http-scheduler-");
        executor.setRejectedExecutionHandler(rejectedExecutionHandler);
        executor.setWaitForTasksToCompleteOnShutdown(true); // Ждем завершения активных HTTP-запросов при рестарте пода
        executor.setAwaitTerminationSeconds(15);          // Максимум 15 секунд ожидания перед принудительной остановкой
        executor.initialize();
        return executor;
    }
}
