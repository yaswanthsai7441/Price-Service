package com.PriceRenewal;

import org.junit.jupiter.api.Assertions.assertEquals;
import org.junit.jupiter.api.Assertions.assertFalse;
import org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;


class PriceRenewalTest {

    @Test
    void batchIsAtomic() {
    	PriceServiceImplementation service = new PriceServiceImplementation();

        service.startBatch("b1");
        service.uploadChunk("b1", List.of(
                new PriceRecord("A", Instant.now(), 100)
        ));

        // Should not be visible yet
        assertTrue(service.getLastPrices(List.of("A")).isEmpty());

        service.completeBatch("b1");

        assertEquals(100,
                service.getLastPrices(List.of("A")).get("A").getPayload());
    }

    @Test
    void lastPriceDeterminedByAsOf() {
    	PriceServiceImplementation service = new PriceServiceImplementation();

        service.startBatch("b1");
        service.uploadChunk("b1", List.of(
                new PriceRecord("A",
                        Instant.parse("2024-01-01T00:00:00Z"), 100)
        ));
        service.completeBatch("b1");

        service.startBatch("b2");
        service.uploadChunk("b2", List.of(
                new PriceRecord("A",
                        Instant.parse("2023-01-01T00:00:00Z"), 50)
        ));
        service.completeBatch("b2");

        assertEquals(100,
                service.getLastPrices(List.of("A")).get("A").getPayload());
    }

    @Test
    void cancelledBatchIsDiscarded() {
    	PriceServiceImplementation service = new PriceServiceImplementation();

        service.startBatch("b1");
        service.uploadChunk("b1", List.of(
                new PriceRecord("A", Instant.now(), 100)
        ));
        service.cancelBatch("b1");

        assertTrue(service.getLastPrices(List.of("A")).isEmpty());
    }

    @Test
    void supportsParallelUpload() throws Exception {
    	PriceServiceImplementation service = new PriceServiceImplementation();
        service.startBatch("b1");

        ExecutorService executor = Executors.newFixedThreadPool(4);

        Runnable task = () -> {
            service.uploadChunk("b1", List.of(
                    new PriceRecord("A",
                            Instant.now(), ThreadLocalRandom.current().nextInt())
            ));
        };

        for (int i = 0; i < 10; i++) {
            executor.submit(task);
        }

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        service.completeBatch("b1");

        assertFalse(service.getLastPrices(List.of("A")).isEmpty());
    }
}