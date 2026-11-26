FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER airflow
COPY --chown=airflow:root docker/requirements-runtime.txt /tmp/requirements-runtime.txt
RUN pip install --no-cache-dir 'apache-airflow==2.10.5' -r /tmp/requirements-runtime.txt \
    && pip check
# Hadoop 3.3.4 ships with PySpark 3.5.4. Install matching S3A jars once at build time.
RUN python -c "import pathlib, urllib.request, pyspark; p=pathlib.Path(pyspark.__file__).parent/'jars'; base='https://repo.maven.apache.org/maven2/'; paths=['org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar','com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar']; [urllib.request.urlretrieve(base+x,p/x.rsplit('/',1)[-1]) for x in paths]"
