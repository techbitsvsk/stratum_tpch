FROM alpine:3.20
RUN apk add --no-cache curl && \
    wget -q "https://dl.min.io/client/mc/release/linux-amd64/mc" \
         -O /usr/local/bin/mc && \
    chmod +x /usr/local/bin/mc
