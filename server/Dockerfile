# 先在仓库根目录完成 Maven 打包，再运行 docker build -t wind-tianshu-server:local server
ARG JRE_IMAGE=eclipse-temurin:25-jre
FROM ${JRE_IMAGE}
# 使用已验证的可执行 JAR，镜像构建无需 Wind 私有 Maven 仓库或凭证。
RUN if ! command -v curl >/dev/null; then \
        apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*; \
    fi && curl --version \
    && groupadd -r tianshu && useradd -r -g tianshu -d /app -s /sbin/nologin tianshu \
    && mkdir -p /app/data && chown tianshu:tianshu /app/data
WORKDIR /app
COPY target/wind-tianshu-server-*-exec.jar /app/wind-tianshu-server.jar
USER tianshu
ENV TIANSHU_PORT=8080 \
    TIANSHU_JDBC_URL=jdbc:h2:file:/app/data/tianshu \
    JAVA_OPTS="-XX:MaxRAMPercentage=75.0"
VOLUME ["/app/data"]
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
    CMD curl --noproxy '*' -fsS --max-time 2 "http://127.0.0.1:${TIANSHU_PORT}/health" || exit 1
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/wind-tianshu-server.jar"]
