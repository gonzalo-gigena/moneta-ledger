FROM postgres:17
RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-17-partman python3-venv \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/patroni \
 && /opt/patroni/bin/pip install --no-cache-dir 'patroni[etcd3,psycopg3]>=4.0'
COPY patroni.yml /etc/patroni.yml
USER postgres
CMD ["/opt/patroni/bin/patroni", "/etc/patroni.yml"]
