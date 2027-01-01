#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

FROM docker.io/apache/spark:3.5.10-java17

ENV PYSPARK_PYTHON=/home/spark/venv/bin/python \
    PYTHONPATH="${SPARK_HOME}/python/:${SPARK_HOME}/python/lib/py4j-0.10.9.7-src.zip:/home/spark/venv/lib/python3.11/site-packages" \
    UV_PROJECT_ENVIRONMENT=/home/spark/venv \
    UV_PYTHON_INSTALL_DIR=/home/spark/.local/share/uv/python \
    UV_TOOL_DIR=/home/spark/.local/share/uv/tools

USER root

RUN apt-get update -y && \
    apt-get install -y python3-venv && \
    mkdir -p /home/spark && \
    chown -R spark /home/spark && \
    usermod -d /home/spark spark

USER spark

WORKDIR /home/spark

COPY --chown=spark client /home/spark/client
COPY --chown=spark spec /home/spark/spec
COPY --chown=spark regtests/requirements.txt /tmp
COPY --chown=spark regtests/notebook_requirements.txt /tmp

# The Polaris Spark client and the Iceberg Spark runtime must be in the same directory, so that the client finds the
# Iceberg classes.
# `[0-9T]` matches the last character of the version: a digit for releases, `T` for `-SNAPSHOT`. So only the main jar is
# copied, but not the jars with a classifier, for example `polaris-spark-3.5_2.12-<version>-sources.jar`.
COPY --chown=spark plugins/spark/v3.5/spark/build/2.12/libs/polaris-spark-3.5_2.12-*[0-9T].jar /opt/spark/jars/
# Must be the Iceberg version that the Polaris Spark client is built against, see gradle/libs.versions.toml
ARG ICEBERG_VERSION=1.12.0
ADD --chown=spark https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar /opt/spark/jars/

RUN python3 -m venv /home/spark/uv-venv && \
    /home/spark/uv-venv/bin/pip install -r /tmp/requirements.txt && \
    cd /home/spark/client/python && \
    /home/spark/uv-venv/bin/uv python install 3.11 && \
    /home/spark/uv-venv/bin/uv lock --python 3.11 && \
    /home/spark/uv-venv/bin/uv sync --python 3.11 --all-extras && \
    /home/spark/uv-venv/bin/uv pip install --python /home/spark/venv/bin/python -r /tmp/notebook_requirements.txt

EXPOSE 8888
CMD ["/home/spark/venv/bin/jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--NotebookApp.token=''"]
