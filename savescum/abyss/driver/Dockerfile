FROM oven/bun:1-slim
ARG HEGEL_VERSION=0.6.3
WORKDIR /app
RUN printf '{"name":"iggy-abyss-driver","private":true}\n' > /app/package.json \
    && bun add "@hegeldev/hegel@${HEGEL_VERSION}" "@hegeldev/hegel-linux-x64@${HEGEL_VERSION}"
COPY savescum.ts driver.ts /app/
CMD ["bun", "run", "/app/driver.ts"]
