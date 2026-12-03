package org.pipelineframework.cli;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.eclipse.microprofile.context.spi.ContextManagerProvider;
import org.junit.jupiter.api.Test;
import org.pipelineframework.TpfLocalDevRuntime;

import static org.junit.jupiter.api.Assertions.assertNotNull;

class ContextManagerProviderInitializationTest {

    @Test
    void concurrentInitializationNeverThrowsAlreadySet() throws Exception {
        ContextManagerProvider previous = ContextManagerProvider.INSTANCE.getAndSet(null);
        int threads = 16;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<ContextManagerProvider>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    TpfLocalDevRuntime.ensureContextManagerProviderInitialized();
                    return ContextManagerProvider.instance();
                }));
            }
            ready.await();
            start.countDown();
            for (Future<ContextManagerProvider> future : futures) {
                assertNotNull(future.get());
            }
        } finally {
            pool.shutdownNow();
            if (ContextManagerProvider.INSTANCE.get() == null && previous != null) {
                ContextManagerProvider.INSTANCE.compareAndSet(null, previous);
            }
        }
    }
}
