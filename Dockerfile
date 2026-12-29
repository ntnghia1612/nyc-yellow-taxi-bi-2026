ARG MAGE_IMAGE=mageai/mageai:0.9.81-python3.11@sha256:fbbd9840af627a8e248b04ea1586c3d7d3dc34038e11d232fc7be0b97a42a7a0
FROM ${MAGE_IMAGE}

ARG PROJECT_NAME=nyc_yellow_taxi_bi_2026
ENV USER_CODE_PATH=/home/src/${PROJECT_NAME}
ENV PYTHONPATH=/home/src/${PROJECT_NAME}

COPY requirements.mage.txt /tmp/requirements.mage.txt
RUN pip install --no-cache-dir -r /tmp/requirements.mage.txt && rm -f /tmp/requirements.mage.txt

WORKDIR /home/src

