FROM node:22-alpine AS build

WORKDIR /app
COPY . .
RUN npm ci
RUN npm run build
RUN npm prune --omit=dev

FROM node:22-alpine AS runtime

ENV NODE_ENV=production
WORKDIR /app
COPY --from=build --chown=node:node /app/node_modules ./node_modules
COPY --from=build --chown=node:node /app/shared/package.json ./shared/package.json
COPY --from=build --chown=node:node /app/shared/dist ./shared/dist
COPY --from=build --chown=node:node /app/services/api/package.json ./services/api/package.json
COPY --from=build --chown=node:node /app/services/api/dist ./services/api/dist

USER node
CMD ["node", "services/api/dist/index.js"]
