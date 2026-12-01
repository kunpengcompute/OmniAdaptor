/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * OmniAdaptor is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan
 * PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *         http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
 * KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package com.huawei.omniruntime.flink.runtime.io.network.partition;

import org.junit.jupiter.api.Test;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class ReadyChannelQueueTest {
    @Test
    void coalescesNotificationsAndRotatesChannels() throws Exception {
        ReadyChannelQueue<String> ready = new ReadyChannelQueue<>();
        ready.add("a");
        ready.add("a");
        ready.add("b");
        assertEquals("a", ready.take());
        ready.add("a");
        assertEquals("b", ready.take());
        assertEquals("a", ready.take());
        assertNull(ready.poll());
    }

    @Test
    void arrivalAfterDequeueIsNotLost() throws Exception {
        ReadyChannelQueue<Integer> ready = new ReadyChannelQueue<>();
        ready.add(1);
        assertEquals(1, ready.take());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            executor.submit(() -> ready.add(1)).get(5, TimeUnit.SECONDS);
            assertEquals(1, ready.take());
            assertNull(ready.poll());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void closeWakesIdleConsumerAndRejectsLateNotifications() throws Exception {
        ReadyChannelQueue<Integer> ready = new ReadyChannelQueue<>();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch entered = new CountDownLatch(1);
        try {
            Future<Integer> waiting = executor.submit(() -> {
                entered.countDown();
                return ready.take();
            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            ready.close();
            assertNull(waiting.get(5, TimeUnit.SECONDS));
            ready.add(1);
            assertNull(ready.poll());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentArrivalsDuringDrainDoNotStrandData() throws Exception {
        ReadyChannelQueue<Integer> ready = new ReadyChannelQueue<>();
        AtomicInteger produced = new AtomicInteger();
        AtomicInteger consumed = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        final int count = 20000;
        try {
            Future<?> consumer = executor.submit(() -> {
                try {
                    while (consumed.get() < count) {
                        assertNotNull(ready.take());
                        int available = produced.get();
                        consumed.set(available);
                        if (produced.get() > available) {
                            ready.add(1);
                        }
                    }
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            });
            Future<?> producer = executor.submit(() -> {
                for (int i = 0; i < count; ++i) {
                    produced.incrementAndGet();
                    ready.add(1);
                }
            });
            producer.get(10, TimeUnit.SECONDS);
            consumer.get(10, TimeUnit.SECONDS);
            assertEquals(count, consumed.get());
        } finally {
            ready.close();
            executor.shutdownNow();
        }
    }
}
