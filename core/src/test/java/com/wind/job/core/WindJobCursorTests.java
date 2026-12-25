package com.wind.job.core;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WindJobCursorTests {

    @Test
    void testOnlyFullPageAdvancesCursor() {
        List<Integer> items = new ArrayList<>(List.of(7, 9));
        WindJobCursor<Integer, Integer> full = WindJobCursor.ofPage(items, 2, id -> id);
        items.clear();

        assertEquals(List.of(7, 9), full.items());
        assertTrue(full.hasNext());
        assertEquals(9, full.nextCursor());
        assertFalse(WindJobCursor.ofPage(List.of(7), 2, id -> id).hasNext());
        assertEquals(4, WindJobCursor.ofPageNo(full.items(), 2, 3).nextCursor());
        assertFalse(WindJobCursor.ofPageNo(full.items(), 3, 3).hasNext());
        assertNull(WindJobCursor.of(List.of(), "stale").nextCursor());
        assertThrows(IllegalArgumentException.class, () -> WindJobCursor.ofPageNo(items, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> WindJobCursor.ofPage(items, -1, id -> id));

        WindJobCursorReader<Integer, Integer> standaloneReader = (ctx, cur) -> cur == null
                ? WindJobCursor.ofPage(List.of(7, 9), 2, id -> id)
                : WindJobCursor.empty();
        assertEquals(List.of(7, 9), standaloneReader.next(WindJobContext.single("reader", Map.of()), null).items());
        assertFalse(standaloneReader.next(WindJobContext.single("reader", Map.of()), 9).hasNext());
    }

    @Test
    void testConcurrentShardsKeepIndependentKeysetCursors() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        ConcurrentLinkedQueue<Integer> consumed = new ConcurrentLinkedQueue<>();
        WindCursorJobHandler<Integer, Integer> handler = new WindCursorJobHandler<>() {
            @Override
            public String getName() {
                return "export";
            }

            @Override
            public WindJobCursor<Integer, Integer> next(WindJobContext context, @Nullable Integer cursor) {
                int base = context.getShard().index() * 100;
                if (cursor == null) {
                    awaitBarrier(barrier);
                    return WindJobCursor.ofPage(List.of(base + 1, base + 2), 2, id -> id);
                }
                assertEquals(base + 2, cursor);
                return WindJobCursor.ofPage(List.of(cursor + 1), 2, id -> id);
            }

            @Override
            public void consume(WindJobContext context, List<Integer> items) {
                consumed.addAll(items);
            }
        };

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<Void> first = pool.submit(() -> {
                handler.execute(WindJobContext.sharded("east", 0, 2, null));
                return null;
            });
            Future<Void> second = pool.submit(() -> {
                handler.execute(WindJobContext.sharded("west", 1, 2, null));
                return null;
            });
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
        }

        assertEquals(List.of(1, 2, 3, 101, 102, 103), consumed.stream().sorted().toList());
    }

    @Test
    void testStopAtBatchBoundaryAndDoNotConsumeEmptyBatch() throws Exception {
        AtomicBoolean stop = new AtomicBoolean();
        List<String> delivered = new ArrayList<>();
        WindCursorJobHandler<String, String> handler = new WindCursorJobHandler<>() {
            @Override
            public String getName() {
                return "drain";
            }

            @Override
            public WindJobCursor<String, String> next(WindJobContext context, @Nullable String cursor) {
                if (context.getJobCode().equals("empty")) {
                    return WindJobCursor.empty();
                }
                if (cursor != null || stop.get()) {
                    throw new AssertionError("停机后不能继续拉取");
                }
                stop.set(true);
                return WindJobCursor.of(List.of("accepted"), "next");
            }

            @Override
            public void consume(WindJobContext context, List<String> items) {
                assertFalse(items.isEmpty());
                delivered.addAll(items);
            }
        };

        WindJobContext context = WindJobContext.builder("drain").stopSignal(stop::get).build();
        handler.execute(context);
        handler.execute(context);
        handler.execute(WindJobContext.single("empty", Map.of()));

        assertEquals(List.of("accepted"), delivered);
    }

    private static void awaitBarrier(CyclicBarrier barrier) {
        try {
            barrier.await(3, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        } catch (BrokenBarrierException | TimeoutException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
