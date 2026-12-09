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
COPY --from=build --chown=node:node /app/services/incident-service/package.json ./services/incident-service/package.json
COPY --from=build --chown=node:node /app/services/incident-service/dist ./services/incident-service/dist

USER node
CMD ["node", "services/incident-service/dist/index.js"]
