package com.wind.job.core;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.function.Function;

/**
 * {@link WindJobCursorReader#next} 单次读取返回的不可变批次结果与推进游标载体。
 *
 * <p>核心职责与终止不变量：
 * <ul>
 *   <li>构造时对 {@code items} 做防御性只读拷贝，且当 {@code items} 为空时自动清空残余 {@code nextCursor}，消除“空批却仍继续死循环翻页”的隐患；</li>
 *   <li>{@code items.isEmpty()}：当前分片已无待处理数据，{@link WindCursorJobHandler} 不调用 {@code consume} 直接正常收口；</li>
 *   <li>{@code !items.isEmpty() && nextCursor == null}：消费完当前最后一批数据后立即收口，省去多余的尾轮空查询；</li>
 *   <li>{@code !items.isEmpty() && nextCursor != null}：当前批次消费成功后，携带 {@code nextCursor} 进入下一轮读取。</li>
 * </ul>
 *
 * @param items      当前批次的只读数据副本，空列表表示本次分片读取已结束
 * @param nextCursor 下一轮读取的推进游标，为空时表示当前批次即末批
 * @param <T>        数据元素类型
 * @param <C>        游标状态类型（如 {@code Long} 主键、{@code String} 令牌或 {@code Integer} 页码）
 */
@NullMarked
public record WindJobCursor<T, C>(
        List<T> items,
        @Nullable C nextCursor
) {

    public WindJobCursor {
        items = List.copyOf(items);
        if (items.isEmpty()) {
            nextCursor = null;
        }
    }

    /**
     * 判断本批消费后是否仍需继续拉取。
     *
     * @return 仅非空批且存在下一游标时为 true
     */
    public boolean hasNext() {
        return !items.isEmpty() && nextCursor != null;
    }

    /**
     * 表示已无可消费的数据。
     *
     * @param <T> 数据元素类型
     * @param <C> 游标类型
     * @return 不调用消费方法的空批
     */
    public static <T, C> WindJobCursor<T, C> empty() {
        return new WindJobCursor<>(List.of(), null);
    }

    /**
     * 标记最后一批，不再发起下一次拉取。
     *
     * @param <T> 数据元素类型
     * @param <C> 游标类型
     * @param items 本批数据
     * @return 游标为空的批次
     */
    public static <T, C> WindJobCursor<T, C> last(List<T> items) {
        return new WindJobCursor<>(items, null);
    }

    /**
     * 按业务游标构造批次。
     *
     * @param <T> 数据元素类型
     * @param <C> 游标类型
     * @param items 本批数据
     * @param nextCursor 下一游标，空值表示末批
     * @return 空批会自动清除游标
     */
    public static <T, C> WindJobCursor<T, C> of(List<T> items, @Nullable C nextCursor) {
        return new WindJobCursor<>(items, nextCursor);
    }

    /**
     * 按末条数据提取游标，不满一页时直接结束。
     *
     * @param <T> 数据元素类型
     * @param <C> 游标类型
     * @param items 排序后的单页数据
     * @param pageSize 每页上限
     * @param cursorExtractor 满页时从最后一条数据提取游标
     * @return 保留原始顺序的批次
     * @throws IllegalArgumentException 每页上限小于 1
     */
    public static <T, C> WindJobCursor<T, C> ofPage(List<T> items, int pageSize, Function<T, C> cursorExtractor) {
        if (pageSize < 1) {
            throw new IllegalArgumentException("每页数量至少为 1");
        }
        if (items.size() < pageSize) {
            return last(items);
        }
        return of(items, cursorExtractor.apply(items.getLast()));
    }

    /**
     * 按页码分页，满页时将当前页码加一。
     *
     * @param <T> 数据元素类型
     * @param items 本页数据
     * @param pageSize 每页上限
     * @param currentPageNo 本次查询的页码
     * @return 不满一页时无后续页码
     * @throws IllegalArgumentException 每页上限小于 1
     * @throws ArithmeticException 下一页码超出整数范围
     */
    public static <T> WindJobCursor<T, Integer> ofPageNo(List<T> items, int pageSize, int currentPageNo) {
        if (pageSize < 1) {
            throw new IllegalArgumentException("每页数量至少为 1");
        }
        if (items.size() < pageSize) {
            return last(items);
        }
        return of(items, Math.incrementExact(currentPageNo));
    }
}
