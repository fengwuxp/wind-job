package com.wind.tianshu.jdbc;

import com.wind.tianshu.exception.SchedulerException;
import com.wind.tianshu.spi.ScheduleCalculator;
import org.jspecify.annotations.NullMarked;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Path;

/**
 * 单活动 Server 的 H2 文件存储。所有调用在私有连接上完成独立事务和同步确认，
 * 不加入宿主业务事务；同一目录仅允许一个实例，跨线程操作串行。
 * 提交或同步失败后本实例停止服务，关闭并重新打开后按原请求核对结果。
 *
 * @author wuxp
 * @since 2026-11-02
 */
@NullMarked
public final class EmbeddedSchedulerStore extends AbstractJdbcSchedulerStore {

    private EmbeddedSchedulerStore(EmbeddedDatabase database, JsonMapper mapper, ScheduleCalculator calculator) {
        super(database, mapper, calculator);
    }

    /**
     * 在新目录或已有空目录显式初始化。目录已有数据时 REQUEST_CONFLICT，不覆盖或清理。
     * @param directory 专属持久数据目录
     * @param mapper 参数快照映射器；内部副本启用非 ASCII 转义
     * @param calculator 宿主提供的 Cron 计算能力，不影响存储权威时间
     * @return 持有目录所有权的存储，宿主负责关闭
     */
    public static EmbeddedSchedulerStore create(Path directory, JsonMapper mapper, ScheduleCalculator calculator) {
        return construct(directory, mapper, calculator, true);
    }

    /**
     * 恢复已有且版本匹配的数据库，不初始化或覆盖数据。
     * @param directory 原有专属数据目录
     * @param mapper 快照映射器，内部独立配置不修改宿主实例
     * @param calculator 宿主计划计算能力
     * @return 持有目录所有权的存储；缺库、目录占用或损坏报 UNAVAILABLE
     */
    public static EmbeddedSchedulerStore open(Path directory, JsonMapper mapper, ScheduleCalculator calculator) {
        return construct(directory, mapper, calculator, false);
    }

    /**
     * 将已关闭的 schema 1/2 数据库复制到新目录并升级为 schema 3，不打开或改写源数据库。
     * 失败副本保留并禁止普通恢复；成功后须由部署方隔离旧实例再切换，新写入后不能无损退回旧快照。
     *
     * @param source 原数据库目录，必须已完成关闭，升级期间持有源文件和目录锁
     * @param target 尚不存在的新目录，父目录必须存在，不能位于源目录内
     * @param mapper 读取原快照的映射器
     * @throws SchedulerException 路径、版本、锁、快照或同步/关闭校验失败
     */
    public static void upgradeCopy(Path source, Path target, JsonMapper mapper) {
        EmbeddedStoreMigration.upgradeCopy(source, target, mapper);
    }

    private static EmbeddedSchedulerStore construct(Path directory, JsonMapper mapper, ScheduleCalculator calculator, boolean create) {
        EmbeddedDatabase database = EmbeddedDatabase.open(directory, create);
        try {
            return new EmbeddedSchedulerStore(database, mapper, calculator);
        } catch (RuntimeException | Error error) {
            try {
                database.close();
            } catch (RuntimeException closeFailure) {
                error.addSuppressed(closeFailure);
            }
            throw error;
        }
    }

}
