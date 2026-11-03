# 先在仓库根目录用 JDK 25 执行 Maven clean verify，再以 server 为构建上下文。
# 发布时可用 JAVA_IMAGE 传入已核验的镜像摘要，避免基础镜像标签漂移。
ARG JAVA_IMAGE=eclipse-temurin:25-jre-noble
FROM ${JAVA_IMAGE}

LABEL org.opencontainers.image.title="Wind Tianshu Server"
WORKDIR /opt/tianshu
RUN mkdir -p /var/lib/tianshu && chown 10001:10001 /var/lib/tianshu
COPY target/wind-tianshu-server.jar server.jar
COPY target/lib/ lib/
ENV TIANSHU_DATA_DIR=/var/lib/tianshu \
    TIANSHU_BIND_ADDRESS=0.0.0.0 \
    TIANSHU_PORT=8080
USER 10001:10001
EXPOSE 8080
STOPSIGNAL SIGTERM
ENTRYPOINT ["java", "-cp", "/opt/tianshu/server.jar:/opt/tianshu/lib/*", "com.wind.tianshu.server.bootstrap.WindJobServerApplication"]
CMD ["serve"]
