FROM postgres:17-alpine
RUN apk add --no-cache python3 py3-pip py3-psutil py3-psycopg2 py3-yaml \
    && python3 -m venv --system-site-packages /opt/patroni \
    && /opt/patroni/bin/pip install --no-cache-dir 'patroni[etcd3]==4.0.6' \
    && mkdir -p /home/postgres/pgdata \
    && chown postgres:postgres /home/postgres/pgdata
COPY patroni.yml /etc/patroni.yml
COPY --chmod=755 start.sh /usr/local/bin/start-wallet-shard
USER postgres
ENTRYPOINT ["/usr/local/bin/start-wallet-shard"]
