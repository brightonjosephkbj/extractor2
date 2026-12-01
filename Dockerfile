FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg curl unzip \
    && rm -rf /var/lib/apt/lists/*

# Deno is required by yt-dlp for YouTube's player JS (signature deciphering).
# Without it, extraction fails with "No supported JavaScript runtime could be found".
RUN curl -fsSL https://deno.land/install.sh | DENO_INSTALL=/usr/local sh
ENV PATH="/usr/local/bin:${PATH}"
ENV HOME=/tmp

WORKDIR /app
COPY requirements.txt .
ARG YTDLP_BUILD=20261130
RUN pip install --no-cache-dir -U -r requirements.txt
COPY . .

ENV PORT=8080
EXPOSE 8080

CMD gunicorn -b 0.0.0.0:${PORT:-8080} app:app --workers 1 --threads ${THREADS:-12} --timeout 300
