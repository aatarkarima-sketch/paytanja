FROM apache/spark:4.1.0
USER root
RUN python3 -m pip install --no-cache-dir cassandra-driver \
 || python3 -m pip install --no-cache-dir --break-system-packages cassandra-driver
