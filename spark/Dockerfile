FROM bitnami/spark:3.4.1

USER root

# Install Python packages
RUN pip install --no-cache-dir \
    pyspark==3.4.1 \
    pyiceberg==0.5.1 \
    boto3==1.29.7

USER 1001
