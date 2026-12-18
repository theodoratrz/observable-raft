#!/bin/bash
# Regenerates raft_pb2.py / raft_pb2_grpc.py from the shared raft.proto.
# Run this after `pip install -r requirements.txt` and whenever raft.proto changes.
set -euo pipefail
cd "$(dirname "$0")"

# src/raft.proto is the single source of truth; keep this copy in sync.
# (Skipped when building the load generator image, which only has this dir.)
if [ -f ../src/raft.proto ]; then
  cp ../src/raft.proto proto/raft.proto
fi

python3 -m grpc_tools.protoc \
  -I proto \
  --python_out=. \
  --grpc_python_out=. \
  --pyi_out=. \
  proto/raft.proto

echo "Generated raft_pb2.py, raft_pb2_grpc.py, raft_pb2.pyi"
