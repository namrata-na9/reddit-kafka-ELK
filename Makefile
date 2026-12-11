# Convenience targets. Run `make help` to list them.
PY := .venv/bin/python

.PHONY: help install up down consumer consumer-console produce stream top dashboard clean

help:            ## Show this help
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-18s %s\n", $$1, $$2}'

install:         ## Create .venv and install Python deps + spaCy model
	python3.11 -m venv .venv
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -r requirements.txt
	$(PY) -m spacy download en_core_web_sm

up:              ## Start Kafka, Elasticsearch, Logstash, Kibana (+ topics, dashboard)
	./scripts/start_stack.sh

down:            ## Stop the stack
	./scripts/stop_stack.sh

consumer:        ## Run the Spark NER streaming job (Kafka -> Kafka)
	$(PY) src/ner_consumer.py

consumer-console: ## Run the Spark job printing counts to the console
	$(PY) src/ner_consumer.py --sink console

produce:         ## Publish comments from current hot posts (batch mode)
	$(PY) src/producer.py --mode batch --limit 30 --max-comments 3000

stream:          ## Follow new comments live (Ctrl+C to stop)
	$(PY) src/producer.py --mode stream

top:             ## Print the top entities from Elasticsearch
	$(PY) scripts/top_entities.py

dashboard:       ## Regenerate kibana/dashboard.ndjson
	$(PY) scripts/make_dashboard.py

clean:           ## Delete local runtime state (Kafka/ES data, checkpoints, logs)
	rm -rf .data .checkpoints .logs
