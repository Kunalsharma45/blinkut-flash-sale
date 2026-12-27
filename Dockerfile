# syntax=docker/dockerfile:1.7

FROM node:24.24.0-slim AS base
RUN npm install -g --allow-scripts=pnpm pnpm@12.30.1
WORKDIR /app

FROM base AS build
COPY package.json pnpm-workspace.yaml pnpm-lock.yaml tsconfig.base.json ./
COPY packages/shared/package.json ./packages/shared/
COPY services/inventory/package.json ./services/inventory/
COPY services/gateway/package.json ./services/gateway/
COPY services/checkout/package.json ./services/checkout/
COPY services/catalog/package.json ./services/catalog/
COPY services/payment-mock/package.json ./services/payment-mock/
COPY services/notification/package.json ./services/notification/
COPY services/ops-copilot/package.json ./services/ops-copilot/
RUN pnpm install --frozen-lockfile

COPY packages/shared ./packages/shared
COPY services ./services
RUN pnpm --filter @blinkut/shared build \
 && pnpm --filter @blinkut/inventory build \
 && pnpm --filter @blinkut/catalog build \
 && pnpm --filter @blinkut/gateway build \
 && pnpm --filter @blinkut/checkout build \
 && pnpm --filter @blinkut/payment-mock build \
 && pnpm --filter @blinkut/notification build \
 && pnpm --filter @blinkut/ops-copilot build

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

FROM node:24.24.0-slim AS seed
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
CMD ["node", "services/inventory/dist/cli/seed.js"]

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
COPY docs/openapi.yaml ./docs/openapi.yaml
USER node
EXPOSE 3000
CMD ["node", "services/gateway/dist/server.js"]

FROM node:24.24.0-slim AS catalog
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/package.json /app/pnpm-workspace.yaml ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages/shared/package.json ./packages/shared/
COPY --from=build /app/packages/shared/node_modules ./packages/shared/node_modules
COPY --from=build /app/packages/shared/dist ./packages/shared/dist
COPY --from=build /app/services/catalog/package.json ./services/catalog/
COPY --from=build /app/services/catalog/node_modules ./services/catalog/node_modules
COPY --from=build /app/services/catalog/dist ./services/catalog/dist
USER node
EXPOSE 3007
CMD ["node", "services/catalog/dist/server.js"]

FROM node:24.24.0-slim AS checkout
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/package.json /app/pnpm-workspace.yaml ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages/shared/package.json ./packages/shared/
COPY --from=build /app/packages/shared/node_modules ./packages/shared/node_modules
COPY --from=build /app/packages/shared/dist ./packages/shared/dist
COPY --from=build /app/services/checkout/package.json ./services/checkout/
COPY --from=build /app/services/checkout/node_modules ./services/checkout/node_modules
COPY --from=build /app/services/checkout/dist ./services/checkout/dist
USER node
EXPOSE 3004
CMD ["node", "services/checkout/dist/server.js"]

FROM node:24.24.0-slim AS payment-mock
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/package.json /app/pnpm-workspace.yaml ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages/shared/package.json ./packages/shared/
COPY --from=build /app/packages/shared/node_modules ./packages/shared/node_modules
COPY --from=build /app/packages/shared/dist ./packages/shared/dist
COPY --from=build /app/services/payment-mock/package.json ./services/payment-mock/
COPY --from=build /app/services/payment-mock/node_modules ./services/payment-mock/node_modules
COPY --from=build /app/services/payment-mock/dist ./services/payment-mock/dist
USER node
EXPOSE 3005
CMD ["node", "services/payment-mock/dist/server.js"]

FROM node:24.24.0-slim AS notification
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/package.json /app/pnpm-workspace.yaml ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages/shared/package.json ./packages/shared/
COPY --from=build /app/packages/shared/node_modules ./packages/shared/node_modules
COPY --from=build /app/packages/shared/dist ./packages/shared/dist
COPY --from=build /app/services/notification/package.json ./services/notification/
COPY --from=build /app/services/notification/node_modules ./services/notification/node_modules
COPY --from=build /app/services/notification/dist ./services/notification/dist
USER node
EXPOSE 3006
CMD ["node", "services/notification/dist/server.js"]

FROM node:24.24.0-slim AS ops-copilot
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/package.json /app/pnpm-workspace.yaml ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages/shared/package.json ./packages/shared/
COPY --from=build /app/packages/shared/node_modules ./packages/shared/node_modules
COPY --from=build /app/packages/shared/dist ./packages/shared/dist
COPY --from=build /app/services/ops-copilot/package.json ./services/ops-copilot/
COPY --from=build /app/services/ops-copilot/node_modules ./services/ops-copilot/node_modules
COPY --from=build /app/services/ops-copilot/dist ./services/ops-copilot/dist
USER node
EXPOSE 3008
CMD ["node", "services/ops-copilot/dist/server.js"]

FROM node:24.24.0-slim AS dlq
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /app/package.json /app/pnpm-workspace.yaml ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/packages/shared/package.json ./packages/shared/
COPY --from=build /app/packages/shared/node_modules ./packages/shared/node_modules
COPY --from=build /app/packages/shared/dist ./packages/shared/dist
USER node
ENTRYPOINT ["node", "packages/shared/dist/cli/dlq.js"]
