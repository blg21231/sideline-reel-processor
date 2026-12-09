# SidelineReel processor service — Cloud Run Jobs image.
# System ffmpeg (via FFMPEG_PATH) is the primary binary source;
# ffmpeg-static in the npm deps is the fallback, mirroring the
# backend's resolution order in lib/ffmpeg.js.
FROM node:22-bookworm-slim

RUN apt-get update \
  && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
  && rm -rf /var/lib/apt/lists/*

ENV NODE_ENV=production \
    FFMPEG_PATH=/usr/bin/ffmpeg

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --omit=dev

COPY lib ./lib
COPY worker.js ./

# Cloud Run Jobs runs the default command once per task execution;
# the worker scans, processes every claimable job, and exits 0.
CMD ["node", "worker.js"]
