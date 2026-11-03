# 独立静态控制台镜像。实际发布时传入已核验的基础镜像摘要。
ARG NGINX_IMAGE=nginx:stable-alpine
FROM ${NGINX_IMAGE}
ENV TIANSHU_SERVER_URL=http://tianshu-server:8080
COPY nginx.conf.template /etc/nginx/templates/default.conf.template
COPY index.html styles.css app.js /usr/share/nginx/html/
EXPOSE 8080
