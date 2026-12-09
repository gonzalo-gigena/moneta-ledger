FROM postgres:17
RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-17-partman python3-venv \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/patroni \
 && /opt/patroni/bin/pip install --no-cache-dir 'patroni[etcd3,psycopg3]>=4.0'
# WAL-G: continuous WAL archiving + base backups to S3-compatible storage (PLAN A14).
ARG WALG_VERSION=v3.0.10
ARG TARGETARCH
RUN set -eu; \
    case "${TARGETARCH:-amd64}" in \
      amd64) a=amd64; sum=ef16ca5fc079feab65c79cfdb75d80ce0d84622a3ab25b1fd2c8a3b9f1e0d9e5 ;; \
      arm64) a=aarch64; sum=b137200f2adef0787ac5b460d0c2be56be0284811bbb42f5f8819daa82058223 ;; \
      *) echo "unsupported arch ${TARGETARCH}"; exit 1 ;; \
    esac; \
    apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*; \
    curl -fsSL -o /usr/local/bin/wal-g "https://github.com/wal-g/wal-g/releases/download/${WALG_VERSION}/wal-g-pg-22.04-${a}"; \
    echo "${sum}  /usr/local/bin/wal-g" | sha256sum -c -; \
    chmod +x /usr/local/bin/wal-g
COPY patroni.yml /etc/patroni.yml
COPY backup.sh restore-drill.sh post-bootstrap.sh /usr/local/bin/
USER postgres
CMD ["/opt/patroni/bin/patroni", "/etc/patroni.yml"]
