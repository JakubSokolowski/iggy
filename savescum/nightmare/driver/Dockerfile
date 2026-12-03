FROM oven/bun:1-slim
WORKDIR /app
COPY package.json /app/
RUN bun install --production
COPY savescum.ts driver.ts /app/
CMD ["bun", "run", "/app/driver.ts"]
