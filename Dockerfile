ARG MAGE_IMAGE=mageai/mageai:latest
FROM ${MAGE_IMAGE}

ARG PROJECT_NAME=nyc_yellow_taxi_bi_2026
ENV USER_CODE_PATH=/home/src/${PROJECT_NAME}
ENV PYTHONPATH=/home/src/${PROJECT_NAME}

COPY requirements.mage.txt /tmp/requirements.mage.txt
RUN pip install --no-cache-dir -r /tmp/requirements.mage.txt && rm -f /tmp/requirements.mage.txt

WORKDIR /home/src
