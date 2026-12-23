# syntax=docker/dockerfile:1.7

FROM node:24.24.0-slim AS base
RUN npm install -g --allow-scripts=pnpm pnpm@12.30.1
WORKDIR /app

FROM base AS build
COPY package.json pnpm-workspace.yaml pnpm-lock.yaml tsconfig.base.json ./
COPY packages/shared/package.json ./packages/shared/
COPY services/inventory/package.json ./services/inventory/
COPY services/gateway/package.json ./services/gateway/
RUN pnpm install --frozen-lockfile

COPY packages/shared ./packages/shared
COPY services ./services
RUN pnpm --filter @blinkut/shared build \
 && pnpm --filter @blinkut/inventory build \
 && pnpm --filter @blinkut/gateway build

FROM node:24.24.0-slim AS migrator
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/package.json /app/pnpm-workspace.yaml ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages/shared/package.json ./packages/shared/
COPY --from=build /app/packages/shared/node_modules ./packages/shared/node_modules
COPY --from=build /app/packages/shared/dist ./packages/shared/dist
COPY --from=build /app/services ./services
USER node
CMD ["node", "packages/shared/dist/cli/migrate.js"]

FROM node:24.24.0-slim AS inventory
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/package.json /app/pnpm-workspace.yaml ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages/shared/package.json ./packages/shared/
COPY --from=build /app/packages/shared/node_modules ./packages/shared/node_modules
COPY --from=build /app/packages/shared/dist ./packages/shared/dist
COPY --from=build /app/services/inventory/package.json ./services/inventory/
COPY --from=build /app/services/inventory/node_modules ./services/inventory/node_modules
COPY --from=build /app/services/inventory/dist ./services/inventory/dist
USER node
EXPOSE 3001
CMD ["node", "services/inventory/dist/server.js"]

FROM node:24.24.0-slim AS gateway
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/package.json /app/pnpm-workspace.yaml ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages/shared/package.json ./packages/shared/
COPY --from=build /app/packages/shared/node_modules ./packages/shared/node_modules
COPY --from=build /app/packages/shared/dist ./packages/shared/dist
COPY --from=build /app/services/gateway/package.json ./services/gateway/
COPY --from=build /app/services/gateway/node_modules ./services/gateway/node_modules
COPY --from=build /app/services/gateway/dist ./services/gateway/dist
USER node
EXPOSE 3000
CMD ["node", "services/gateway/dist/server.js"]
