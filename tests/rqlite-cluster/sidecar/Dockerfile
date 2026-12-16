FROM docker.io/library/python:3.13-alpine
RUN apk add --no-cache iproute2 iputils-arping
COPY sidecar.py /sidecar.py
ENTRYPOINT ["python3", "-u", "/sidecar.py"]
