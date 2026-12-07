# Preserve the production runtime, including the Oxomoc invalid-OAI fix and
# the AWS tooling layered into this image.
ARG IMPACTU_AIRFLOW_BASE=colav/impactu_airflow:base-3.1.0-aws-oxofix
FROM ${IMPACTU_AIRFLOW_BASE}

# mongodump for load_kahi_delivery_dev; same tools release as mongorestore on colav.co.
ARG MONGODB_TOOLS_VERSION=100.18.0
ARG MONGODB_TOOLS_SHA256=6493b75b1b3d882b0e76cc436c3a157127ddb76c4e4bf53fe406f4822620efa8
USER root
RUN curl -fsSL -o /tmp/mongodb-database-tools.deb \
    "https://fastdl.mongodb.org/tools/db/mongodb-database-tools-debian12-x86_64-${MONGODB_TOOLS_VERSION}.deb" && \
    echo "${MONGODB_TOOLS_SHA256}  /tmp/mongodb-database-tools.deb" | sha256sum -c - && \
    apt-get update && \
    apt-get install -y --no-install-recommends /tmp/mongodb-database-tools.deb && \
    rm -rf /var/lib/apt/lists/* /tmp/mongodb-database-tools.deb && \
    mongodump --version

# Add only the runtime dependencies missing from the reconciled base image.
USER airflow
RUN python -m pip install --no-cache-dir --ignore-installed --no-deps \
    "apache-airflow-providers-mongo==5.3.0" \
    "pymongo==4.15.5"

# Copy and install repository code without replacing the preserved runtime.
COPY --chown=airflow:root . /opt/airflow/
RUN python -m pip install --no-cache-dir --no-deps --force-reinstall . && \
    test -d /tmp/oxomoc-fixed && \
    python -m pip install --no-cache-dir --no-deps --force-reinstall /tmp/oxomoc-fixed && \
    python -m pip check

WORKDIR /opt/airflow
