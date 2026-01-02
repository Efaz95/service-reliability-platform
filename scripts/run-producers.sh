#!/usr/bin/env bash
set -euo pipefail

# Run all producers in background, stop all on Ctrl+C

cd "$(dirname "$0")/.."
source venv/bin/activate

export PYTHONPATH=.
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Trap Ctrl+C to kill all background jobs
trap 'echo "Stopping producers..."; kill $(jobs -p) 2>/dev/null; exit 0' SIGINT SIGTERM

echo "Starting producers..."

python producers/api_gateway/producer.py &
python producers/auth/producer.py &
python producers/payments/producer.py &
python producers/search/producer.py &
DEPLOY_INTERVAL_SEC=60 python producers/deploy/producer.py &

echo "✅ All producers running (PIDs: $(jobs -p | tr '\n' ' '))"
echo "Press Ctrl+C to stop all"

# Wait for all background jobs
wait