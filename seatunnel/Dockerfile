# Upgraded 2026-06-09: SeaTunnel 2.3.8 -> 2.3.13.
# Lý do nâng: fix bug Kafka source "low-volume streaming stall" (consume backlog
# xong NGỪNG follow message mới trên single-partition). Config partition-discovery
# trên 2.3.8 KHÔNG chữa nổi; PR #10208 (re-signal NoMoreSplitsEvent sau reader
# re-registration) + #9376 (offset=-1) của 2.3.12/2.3.13 mới fix. Verified E2E
# Oracle→Iceberg = 15s liên tục trên 2.3.13.
#
# connector-iceberg-2.3.13.jar là FAT jar: bundle sẵn Iceberg core 1.6.1 + AWS
# SDK v2 (10153 classes) + S3FileIO + RESTCatalog -> KHÔNG cần thêm iceberg-aws /
# iceberg-aws-bundle thủ công như 2.3.8 (đã bỏ 2 wget đó).
FROM apache/seatunnel:2.3.13

# Oracle JDBC: gỡ ojdbc8 cũ bundled (tránh duplicate oracle.jdbc.OracleDriver),
# thay ojdbc8 21.11 (JDK8 build, khớp runtime, kết nối Oracle 12.1+/19c ổn định).
RUN rm -f /opt/seatunnel/lib/ojdbc8-*.jar /opt/seatunnel/lib/ojdbc8.jar && \
    wget -q https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc8/21.11.0.0/ojdbc8-21.11.0.0.jar \
      -O /opt/seatunnel/lib/ojdbc8-21.11.0.0.jar

# openGauss JDBC (bundled trong image gốc) là fork của pgjdbc, dùng CÙNG tên lớp
# org.postgresql.Driver và đứng trước postgresql-42.x theo thứ tự lib/*. Nó
# không nói được SCRAM-SHA-256 của PostgreSQL ≥14 → mọi source PostgreSQL lỗi
# "Protocol error. Session setup failed" (phát hiện 29/11/2026). Nền tảng không
# hỗ trợ openGauss nên gỡ hẳn.
RUN rm -f /opt/seatunnel/lib/opengauss-jdbc-*.jar \
 && ls /opt/seatunnel/lib | grep -i postgresql

# 2.3.13 tắt Hazelcast REST API mặc định (2.3.8 bật) — app seatunnel_client.py
# cần /hazelcast/rest/maps/* để submit/monitor/stop batch job. Bật lại (endpoint
# groups đã enabled sẵn trong file).
RUN sed -i '/rest-api:/{n;s/enabled: false/enabled: true/}' /opt/seatunnel/config/hazelcast.yaml \
 && grep -A1 'rest-api:' /opt/seatunnel/config/hazelcast.yaml | head -2
