FROM oven/bun:1-slim
ARG HEGEL_VERSION=0.6.3
WORKDIR /app
RUN printf '{"name":"iggy-abyss-driver","private":true}\n' > /app/package.json \
    && bun add "@hegeldev/hegel@${HEGEL_VERSION}" "@hegeldev/hegel-linux-x64@${HEGEL_VERSION}"
COPY jakubsokolowski-savescum-0.1.0.tgz /tmp/savescum-sdk.tgz
RUN mkdir -p /app/node_modules/@jakubsokolowski/savescum \
    && tar -xzf /tmp/savescum-sdk.tgz --strip-components=1 -C /app/node_modules/@jakubsokolowski/savescum \
    && rm -f /tmp/savescum-sdk.tgz
COPY driver.ts /app/
CMD ["bun", "run", "/app/driver.ts"]
