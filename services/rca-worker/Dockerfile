FROM node:20-alpine AS build

WORKDIR /app
COPY . .
RUN npm ci
RUN npm run build
RUN npm prune --omit=dev

FROM node:20-alpine AS runtime

ENV NODE_ENV=production
WORKDIR /app
COPY --from=build --chown=node:node /app/node_modules ./node_modules
COPY --from=build --chown=node:node /app/shared/package.json ./shared/package.json
COPY --from=build --chown=node:node /app/shared/dist ./shared/dist
COPY --from=build --chown=node:node /app/services/rca-worker/package.json ./services/rca-worker/package.json
COPY --from=build --chown=node:node /app/services/rca-worker/node_modules ./services/rca-worker/node_modules
COPY --from=build --chown=node:node /app/services/rca-worker/dist ./services/rca-worker/dist

USER node
CMD ["node", "services/rca-worker/dist/index.js"]
