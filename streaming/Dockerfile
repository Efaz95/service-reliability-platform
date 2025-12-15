FROM apache/spark:3.5.3

USER root
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

RUN mkdir -p /home/spark && chown 1001:1001 /home/spark
ENV HOME=/home/spark

RUN echo "spark:x:1001:1001:spark:/home/spark:/bin/bash" >> /etc/passwd

WORKDIR /app
USER 1001
