package com.wind.tianshu;

import com.wind.tianshu.exception.WindJobCancelledException;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WindDataflowJobHandlerTests {

    /**
     * 单批模式：一次执行只处理第一批，剩余数据留给下次触发。
     */
    @Test
    void testSingleBatchProcessesOneBatch() throws Exception {
        RecordingHandler handler = new RecordingHandler(false, List.of(1, 2), List.of(3));

        handler.execute(new FixedContext(false));

        assertEquals(List.of(List.of(1, 2)), handler.processed);
    }

    /**
     * 流式模式：循环抓取直到返回空列表。
     */
    @Test
    void testStreamingProcessesUntilEmpty() throws Exception {
        RecordingHandler handler = new RecordingHandler(true, List.of(1, 2), List.of(3));

        handler.execute(new FixedContext(false));

        assertEquals(List.of(List.of(1, 2), List.of(3)), handler.processed);
    }

    /**
     * 已取消时不再抓取，抛出取消异常供 Worker 回报为取消。
     */
    @Test
    void testStreamingWithCancelledStopsBeforeFetch() {
        RecordingHandler handler = new RecordingHandler(true, List.of(1));

        assertThrows(WindJobCancelledException.class, () -> handler.execute(new FixedContext(true)));
        assertEquals(List.of(), handler.processed);
    }

    private static final class RecordingHandler implements WindDataflowJobHandler<Integer> {

        private final boolean streaming;

        private final Deque<List<Integer>> batches;

        private final List<List<Integer>> processed = new ArrayList<>();

        @SafeVarargs
        private RecordingHandler(boolean streaming, List<Integer>... batches) {
            this.streaming = streaming;
            this.batches = new ArrayDeque<>(List.of(batches));
        }

        @Override
        public List<Integer> fetch(WindJobContext context) {
            List<Integer> next = batches.poll();
            return next == null ? List.of() : next;
        }

        @Override
        public void process(WindJobContext context, List<Integer> items) {
            processed.add(items);
        }

        @Override
        public boolean streaming() {
            return streaming;
        }
    }

    private record FixedContext(boolean isCancelled) implements WindJobContext {

        @Override
        public String jobName() {
            return "job";
        }

        @Override
        public String runId() {
            return "run";
        }

        @Override
        public Instant scheduledTime() {
            return Instant.EPOCH;
        }

        @Override
        public int shardIndex() {
            return 0;
        }

        @Override
        public int shardTotal() {
            return 1;
        }

        @Override
        public String shardParameter() {
            return "";
        }

        @Override
        public String jobParameter() {
            return "";
        }

        @Override
        public int attempt() {
            return 1;
        }
    }
}
