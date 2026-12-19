FROM oven/bun:1-slim AS sdk-build
WORKDIR /sdk
COPY foreign/node/package.json foreign/node/tsconfig.json /sdk/
COPY foreign/node/src /sdk/src
RUN bun install --ignore-scripts && bun x tsc -p tsconfig.json

FROM oven/bun:1-slim
WORKDIR /app
COPY --from=sdk-build /sdk/package.json /app/sdk/package.json
COPY --from=sdk-build /sdk/dist /app/sdk/dist
COPY savescum/nightmare/driver/package.json /app/
RUN bun install --production --ignore-scripts
COPY savescum/nightmare/driver/jakubsokolowski-savescum-0.1.0.tgz /tmp/savescum-sdk.tgz
RUN mkdir -p /app/node_modules/@jakubsokolowski/savescum \
    && tar -xzf /tmp/savescum-sdk.tgz --strip-components=1 -C /app/node_modules/@jakubsokolowski/savescum \
    && rm -f /tmp/savescum-sdk.tgz
COPY savescum/nightmare/driver/driver.ts /app/
CMD ["bun", "run", "/app/driver.ts"]
