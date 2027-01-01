FROM node:22-bookworm-slim
WORKDIR /app
RUN chown node:node /app
USER node
COPY --chown=node:node package*.json ./
RUN npm ci
COPY --chown=node:node . .
RUN npm run build
CMD ["./node_modules/.bin/vite", "preview", "--host", "0.0.0.0"]
