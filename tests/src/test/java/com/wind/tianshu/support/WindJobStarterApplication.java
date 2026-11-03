package com.wind.tianshu.support;

import com.wind.tianshu.client.HandlerBinding;
import com.wind.tianshu.enums.RecoveryMode;
import com.wind.tianshu.model.HandlerCapability;
import com.wind.tianshu.spring.boot.WindTianshuWorkerLifecycle;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.ApplicationContextException;
import org.springframework.context.annotation.Bean;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * 隔离 Starter 启动失败与关闭超时的子 JVM；仅作为 tests 的运行消费者。
 * 不依赖 Server/Store 类，不通过反射窥视 Worker；使用公开生命周期和真实 HTTP。
 *
 * @author wuxp
 * @since 2026-11-02
 */
public final class WindJobStarterApplication {

    private static final CountDownLatch RELEASE = new CountDownLatch(1);

    private static final CountDownLatch FINISHED = new CountDownLatch(1);

    private WindJobStarterApplication() {
    }

    /**
     * @param args 模式与真实 Server 根地址；只接受 fail-start 或 timeout
     * @throws Exception 子进程握手或生命周期不符合预期
     */
    public static void main(String[] args) throws Exception {
        String mode = args[0];
        if (!mode.equals("fail-start") && !mode.equals("timeout")) {
            throw new IllegalArgumentException("未知 Starter 实验模式");
        }
        SpringApplication application = new SpringApplication(SampleConfiguration.class);
        application.setWebApplicationType(WebApplicationType.NONE);
        application.setRegisterShutdownHook(false);
        application.setBannerMode(Banner.Mode.OFF);
        application.setLogStartupInfo(false);
        Map<String, Object> properties = new HashMap<>();
        properties.put("spring.application.name", "billing");
        properties.put("spring.lifecycle.timeout-per-shutdown-phase", "200ms");
        properties.put("wind.tianshu.server-uri", args[1]);
        properties.put("wind.tianshu.capacity", "1");
        properties.put("wind.tianshu.poll-interval", "25ms");
        properties.put("wind.tianshu.request-timeout", "1s");
        properties.put("wind.tianshu.renew-interval", "1s");
        properties.put("wind.tianshu.safety-margin", "100ms");
        properties.put("wind.tianshu.status-interval", "100ms");
        properties.put("wind.tianshu.shutdown-grace", "100ms");
        application.setDefaultProperties(properties);
        if (mode.equals("fail-start")) {
            try (ConfigurableApplicationContext ignored = application.run("--spring.config.name=tianshu-starter-test")) {
                throw new IllegalStateException("不兼容声明不应成功启动");
            } catch (ApplicationContextException expected) {
                signal("START_FAILED");
            }
            return;
        }
        ConfigurableApplicationContext context = application.run("--spring.config.name=tianshu-starter-test");
        WindTianshuWorkerLifecycle lifecycle = context.getBean(WindTianshuWorkerLifecycle.class);
        try (var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            require(lifecycle.isRunning(), "Worker 未启动");
            signal("STARTED");
            require("CLOSE".equals(input.readLine()), "未收到关闭指令");
            context.close();
            require(lifecycle.isRunning(), "在途 Handler 未退出却被标记停止");
            require(FINISHED.getCount() == 1, "业务不应提前结束");
            signal("STILL_RUNNING");
            require("RELEASE".equals(input.readLine()), "未收到业务放行指令");
            RELEASE.countDown();
            require(FINISHED.await(5, TimeUnit.SECONDS), "业务放行后未结束");
            long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
            while (lifecycle.isRunning() && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(20);
            }
            require(!lifecycle.isRunning(), "自有资源未最终退出");
            signal("STOPPED");
        } finally {
            RELEASE.countDown();
            context.close();
        }
    }

    private static void signal(String value) {
        System.out.println("PROBE " + value);
        System.out.flush();
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class SampleConfiguration {
        @Bean
        HandlerBinding<String> binding() {
            return new HandlerBinding<>("scan", new HandlerCapability("starter-v1", RecoveryMode.NONE), value -> value,
                    (value, execution) -> {
                        signal("ENTERED");
                        if (!RELEASE.await(15, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("实验 Handler 等待超时");
                        }
                        FINISHED.countDown();
                        signal("FINISHED");
                    });
        }
    }
}
