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

FROM docker.io/apache/spark:4.0.5-scala2.13-java17-ubuntu

ENV PYSPARK_PYTHON=/home/spark/venv/bin/python \
    PYTHONPATH="${SPARK_HOME}/python/:${SPARK_HOME}/python/lib/py4j-0.10.9.9-src.zip:/home/spark/venv/lib/python3.10/site-packages"

USER root

# Spark 4.0 ubuntu image creates the spark user with HOME=/nonexistent, thus, we need to run usermod to assign the HOME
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
# copied, but not the jars with a classifier, for example `polaris-spark-4.0_2.13-<version>-sources.jar`.
COPY --chown=spark plugins/spark/v4.0/spark/build/2.13/libs/polaris-spark-4.0_2.13-*[0-9T].jar /opt/spark/jars/
# Must be the Iceberg version that the Polaris Spark client is built against, see gradle/libs.versions.toml
ARG ICEBERG_VERSION=1.12.0
ADD --chown=spark https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.0_2.13-${ICEBERG_VERSION}.jar /opt/spark/jars/

RUN python3 -m venv /home/spark/venv && \
    . /home/spark/venv/bin/activate && \
    pip install -r /tmp/requirements.txt && \
    cd client/python && \
    uv lock && \
    uv sync --active --all-extras && \
    uv pip install -r /tmp/notebook_requirements.txt

EXPOSE 8888
CMD ["/home/spark/venv/bin/jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--NotebookApp.token=''"]
