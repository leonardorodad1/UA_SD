FROM node:22-slim

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --omit=dev

COPY front.js .
COPY public ./public

EXPOSE 3000
CMD ["node", "front.js"]