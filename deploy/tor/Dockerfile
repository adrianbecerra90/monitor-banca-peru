# Proxy Tor para la vigilancia de foros y sitios de filtración (§17). Solo SOCKS interno: no se publica ningún puerto.
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends tor && rm -rf /var/lib/apt/lists/*
COPY torrc /etc/tor/torrc
USER debian-tor
CMD ["tor", "-f", "/etc/tor/torrc"]
