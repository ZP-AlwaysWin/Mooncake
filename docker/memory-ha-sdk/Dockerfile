ARG BASE=mooncake:ha-scanlock-1212-p14
FROM ${BASE}
USER root
COPY align_crypto.py ssl_regression.py /opt/mooncake-ha/packaging/
RUN python3 /opt/mooncake-ha/packaging/align_crypto.py && python3 /opt/mooncake-ha/packaging/ssl_regression.py sdk-first && python3 /opt/mooncake-ha/packaging/ssl_regression.py ssl-first
USER 65532:65532
