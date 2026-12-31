FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL -o /usr/local/bin/edge \
    https://github.com/cloudflare/cloudflared/releases/download/2026.12.2/cloudflared-linux-amd64 \
    && chmod +x /usr/local/bin/edge
WORKDIR /app
COPY notes.py .
ENV PORT=3000
EXPOSE 3000
CMD ["sh", "-c", "python notes.py & exec /usr/local/bin/edge tunnel --no-autoupdate --protocol http2 run"]
