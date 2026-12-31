FROM mcr.microsoft.com/dotnet/runtime:10.0.16
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates iproute2 iptables libfaketime coreutils default-jre-headless \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY server/ /app/server/
COPY client/ /app/client/
COPY runner/ /app/runner/
COPY artifacts/knossos/ /app/artifacts/knossos/
COPY tools/ci/knossos/check.clj /app/tools/ci/knossos/check.clj
COPY start.sh /app/start.sh
RUN chmod +x /app/start.sh
ENTRYPOINT ["/app/start.sh"]
