FROM docker:27-cli AS dockercli

FROM node:20-bookworm-slim

WORKDIR /app

COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker

COPY ai-server/package.json ai-server/package-lock.json* ./
RUN npm install --omit=dev && npm cache clean --force

COPY ai-server/server.js ./
COPY ai-server/public ./public
COPY asterisk/zadarma.fragment.template ./templates/zadarma.fragment.template

ENV NODE_ENV=production

CMD ["node", "server.js"]
