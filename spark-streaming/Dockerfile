FROM bitnami/spark:3.5

USER root

# Install Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Copy application code
COPY spark_processor.py /opt/bitnami/spark/apps/

# Set working directory
WORKDIR /opt/bitnami/spark/apps

USER 1001