# Image for the in-cluster load generator (python_client/loadgen.py).
# Runs inside the cluster so measurements do not go through kubectl
# port-forward, which is slow and breaks when a pod is deleted.
FROM python:3.11.11-slim-bookworm

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY proto/ proto/
COPY generate.sh raft_client.py loadgen.py propose.py monitor.py ./
RUN bash generate.sh

ENTRYPOINT ["python", "loadgen.py"]
