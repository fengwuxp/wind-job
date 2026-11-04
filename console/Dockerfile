# 构建工具仅用于前端编译，最终镜像只包含 Nginx 和 dist 静态资源。
ARG NODE_IMAGE=node:22-alpine
ARG NGINX_IMAGE=nginx:stable-alpine
FROM ${NODE_IMAGE} AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY index.html tsconfig.json vite.config.mjs ./
COPY src/ src/
COPY public/ public/
RUN npm run build

FROM ${NGINX_IMAGE}
ENV TIANSHU_SERVER_URL=http://tianshu-server:8080
COPY nginx.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist/ /usr/share/nginx/html/
EXPOSE 8080
