FROM oven/bun:1

WORKDIR /app

# Dependency layer (re-runs only when package.json or bun.lock change)
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile

# Config files that Vite needs at startup
COPY vite.config.ts tsconfig.json tsconfig.app.json tsconfig.node.json ./
COPY postcss.config.js tailwind.config.js ./
COPY index.html ./

# Source (overridden at runtime by the docker-compose volume mount)
COPY src/ ./src/

EXPOSE 5173

CMD ["bunx", "vite", "--host", "0.0.0.0", "--port", "5173", "--strictPort"]
