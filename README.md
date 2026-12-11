# Real-Time Named-Entity Trends from Reddit
### Kafka · Spark Structured Streaming · spaCy · Elasticsearch · Logstash · Kibana

A streaming big-data pipeline that reads live Reddit comments, finds the **people, organizations, places and products** being talked about, and shows the running counts on a Kibana dashboard that updates as new comments arrive.

![Kibana dashboard](docs/images/kibana-dashboard.png)

---

## Architecture

```mermaid
flowchart LR
    R[Reddit API] -->|PRAW| P[producer.py]
    P -->|JSON comments| K1[(Kafka<br/>reddit-comments)]
    K1 --> S[Spark Structured Streaming<br/>ner_consumer.py<br/>+ spaCy NER]
    S -->|running counts| K2[(Kafka<br/>reddit-entities)]
    K2 --> L[Logstash]
    L -->|upsert by doc_id| E[(Elasticsearch<br/>reddit-entities)]
    E --> KB[Kibana dashboard]
```

| Stage | Component | What it does |
|---|---|---|
| Ingest | `src/producer.py` (PRAW + kafka-python) | Pulls comments from one or more subreddits. It can read the current hot/new/top posts once (**batch**) or follow new comments live (**stream**). Each comment goes to Kafka as a JSON event with metadata, keyed by comment id. |
| Buffer | Apache Kafka 4.0 (KRaft, no ZooKeeper) | Separates the producer from the consumer: Kafka keeps the comments, so Spark can be restarted without losing data. |
| Process | `src/ner_consumer.py` (Spark 3.5 + spaCy) | Parses the JSON, runs spaCy named-entity recognition, normalizes entity names and keeps a **stateful running count** per *(subreddit, entity type, entity)*. Every count that changes is written back to Kafka. |
| Index | Logstash 9 → Elasticsearch 9 | Upserts each count with a deterministic `_id`, so the index always holds exactly one up-to-date document per entity. |
| Visualize | Kibana 9 | Importable dashboard (`kibana/dashboard.ndjson`): totals, top entities, breakdown by type and subreddit. |

---

## Results

One run read **3,000+ comments** from r/technology and r/worldnews (batch mode), then followed r/technology, r/worldnews, r/news and r/politics live for a few minutes. It found **4,830 entity mentions** across **1,223 unique entities**.

```text
$ make top
Total entity mentions: 4,830   Unique entities: 1,223
By type: GPE 1799, ORG 1373, PERSON 699, NORP 588, LOC 210, PRODUCT 52, WORK_OF_ART 40, EVENT 30, FAC 29, LAW 10

  #  Entity                         Type         Mentions
---  ------------------------------ ------------ --------
  1  US                             GPE               348
  2  Ukraine                        GPE               247
  3  AI                             GPE               153
  4  Trump                          PERSON            141
  5  Russia                         GPE               140
  6  Israel                         GPE               131
  7  Microsoft                      ORG               120
  8  Europe                         LOC               117
  9  Argentina                      GPE                99
 10  Xbox                           ORG                87
 11  UK                             GPE                79
 12  Putin                          PERSON             65
 13  EU                             ORG                61
 14  Russian                        NORP               50
 15  IDF                            ORG                49
```

**Spark Structured Streaming UI.** The first micro-batch works through the backlog (about 3,000 comments; `maxOffsetsPerTrigger` caps each batch at 2,000). After that, the job settles into short batches of about 1 second as live comments trickle in:

![Spark Structured Streaming statistics](docs/images/spark-streaming-ui.png)

**Messages on each topic:**

```jsonc
// reddit-comments  (producer -> Spark)
{
  "id": "19tys04o4iesj",
  "subreddit": "worldnews",
  "post_id": "1yib5b6",
  "post_title": "Zelenskyy: We are not getting enough support from the US",
  "author": "<redacted>",
  "body": "The current administration of the US wants the war to end so that they can continue their business deals with Russia. ...",
  "score": 79,
  "created_utc": 1796999490,
  "permalink": "https://reddit.com/r/worldnews/comments/1yib5b6/..."
}

// reddit-entities  (Spark -> Logstash -> Elasticsearch)
{ "doc_id": "technology|GPE|ai", "subreddit": "technology", "label": "GPE",
  "entity": "AI", "entity_key": "ai", "count": 32 }
```

> **Note on accuracy:** `en_core_web_sm` is a small, general-purpose model, so some labels are wrong. Above, *AI* is tagged as a place (GPE), *Trump* sometimes as an ORG, and *devs* as a PERSON. See [Learnings](#learnings).

---

## Project structure

```
.
├── src/
│   ├── config.py          # all settings, read from .env (no hard-coded secrets)
│   ├── producer.py        # Reddit -> Kafka (batch or live stream)
│   ├── ner_consumer.py    # Spark Structured Streaming job: Kafka -> NER -> Kafka
│   └── nlp.py             # spaCy helpers, shipped to Spark workers (model cached per worker)
├── config/
│   ├── elasticsearch.yml  # single-node dev config
│   ├── logstash.conf      # Kafka -> Elasticsearch upsert pipeline
│   └── kibana.yml         # encryption keys come from env vars
├── kibana/dashboard.ndjson        # importable data view + Lens charts + dashboard
├── scripts/
│   ├── start_stack.sh     # start Kafka/ES/Logstash/Kibana, create topics, import dashboard
│   ├── stop_stack.sh
│   ├── make_dashboard.py  # generates kibana/dashboard.ndjson
│   └── top_entities.py    # CLI report of top entities from Elasticsearch
├── docs/images/           # screenshots used in this README
├── .env.example           # template for your local .env
├── Makefile
└── requirements.txt
```

---

## Getting started

### Prerequisites

| Tool | Version used | Download |
|---|---|---|
| Python | 3.11 | |
| Java | 17+ (tested with 22) | needed by Kafka and Spark |
| Apache Kafka | 4.0.0 (Scala 2.13) | https://kafka.apache.org/downloads |
| Elasticsearch | 9.0.0 | https://www.elastic.co/downloads/elasticsearch |
| Logstash | 9.0.0 | https://www.elastic.co/downloads/logstash |
| Kibana | 9.0.0 | https://www.elastic.co/downloads/kibana |
| Reddit API app | "script" type | https://www.reddit.com/prefs/apps |

You don't need a separate Spark download: the `pyspark` pip package includes Spark, and the job fetches the Kafka connector (`spark-sql-kafka-0-10`) on first run.

### 1. Install the Python dependencies

```bash
make install            # creates .venv, installs requirements + spaCy en_core_web_sm
```

### 2. Configure

```bash
cp .env.example .env
```

Fill in `.env`:
- `REDDIT_CLIENT_ID`, `REDDIT_CLIENT_SECRET`, `REDDIT_USER_AGENT` — from your Reddit app
- `REDDIT_SUBREDDITS` — e.g. `technology,worldnews`
- `KIBANA_*_KEY` — three random 32-character strings (`openssl rand -hex 16`)
- `KAFKA_HOME`, `ES_HOME`, `LOGSTASH_HOME`, `KIBANA_HOME` — where you unpacked each tool

`.env` is in `.gitignore`, so your secrets are never committed.

### 3. Start the infrastructure

```bash
make up
```

This starts Kafka in KRaft mode, Elasticsearch, Logstash and Kibana in the background, creates both topics (3 partitions each), installs an Elasticsearch index template and imports the Kibana dashboard. All state is kept in `./.data` and logs in `./.logs`, so your existing installations are **not modified**.

### 4. Run the pipeline (two terminals)

```bash
# Terminal 1: Spark streaming job (Spark UI at http://localhost:4040)
make consumer

# Terminal 2: send comments
make produce            # batch: comments from the current hot posts
make stream             # or: follow new comments live
```

Producer options:

```bash
.venv/bin/python src/producer.py --help
.venv/bin/python src/producer.py --mode batch --subreddits india,technology --sort top --limit 50
.venv/bin/python src/producer.py --mode stream --max-comments 1000
```

### 5. Look at the results

- **Kibana dashboard:** http://localhost:5601/app/dashboards#/view/reddit-ner-dashboard
- **Terminal:** `make top`, or e.g. `.venv/bin/python scripts/top_entities.py --label PERSON`
- **Spark UI:** http://localhost:4040/StreamingQuery/

### 6. Stop

```bash
make down               # stop services
make clean              # optional: wipe Kafka/ES data, Spark checkpoints and logs
```

---

## Design decisions & improvements

This project started as a course assignment and was later rebuilt into a cleaner, reproducible pipeline. The main changes:

| Area | Before | After |
|---|---|---|
| **Secrets** | Reddit secret, Kibana service token and encryption keys hard-coded in source and committed | Everything is read from `.env` (git-ignored); `.env.example` documents each value |
| **Repo hygiene** | Whole virtualenv (about 14.5k files) committed | `.gitignore`, `requirements.txt`, `make install` |
| **Message format** | Raw comment text only | JSON event with id, subreddit, post, author, score, timestamp and permalink; the comment id is the Kafka key |
| **Producer throughput** | `flush()` after every message (one network round trip per comment) | Async sends with batching (`linger_ms`), gzip compression, `acks=all`, retries and delivery callbacks |
| **Ingestion modes** | One hard-coded subreddit, hot posts only | Several subreddits, `hot/new/top/rising` batch or **live stream** mode; skips deleted/removed/AutoModerator comments |
| **NLP performance** | spaCy model loaded on the driver and pickled into every task; full pipeline run | Model loaded **once per Python worker** (`lru_cache` in a module shipped with `addPyFile`); parser/tagger/lemmatizer turned off because only NER is needed |
| **Entity quality** | Raw `ent.text`, every label | Labels kept and filtered (PERSON, ORG, GPE, ...), URLs removed, names normalized (`the`, possessive `'s`, punctuation), case-insensitive grouping |
| **Spark tuning** | 200 shuffle partitions for a tiny local stream; no back-pressure | `shuffle.partitions=4`, `maxOffsetsPerTrigger`, fixed trigger interval, `failOnDataLoss=false`, checkpoint inside the project |
| **Elasticsearch writes** | `document_id = entity`: the same entity from different subreddits overwrote each other | Composite `doc_id = subreddit\|label\|entity` with `doc_as_upsert`, plus an index template that maps fields as `keyword` for aggregations |
| **Setup** | Manual edits to each tool's install config | `make up` uses project-local configs and data dirs; the dashboard is saved as code (`scripts/make_dashboard.py`) |

---

## Learnings

**Streaming & Kafka**
- **Kafka separates the two sides.** The producer can run in bursts while Spark is stopped; when Spark restarts from its checkpoint, it continues exactly where it left off. Seeing this happen made "durable log" concrete.
- **Flushing after every message hurts throughput.** The original producer flushed after each send. Letting the client batch (`linger_ms`) and confirm delivery through callbacks is much faster and still reliable (`acks=all`).
- **Kafka 4.0 has no ZooKeeper.** In KRaft mode the storage directory has to be formatted with a cluster id before the first start (`kafka-storage.sh format`).
- **Message keys matter.** Keying by comment id spreads comments evenly across partitions while keeping each key on one partition.

**Spark Structured Streaming**
- **Output modes:** a running `groupBy().count()` needs `update` (or `complete`) mode; `append` isn't allowed for aggregations without a watermark. `update` sends only the rows that changed, which suits an upsert sink.
- **Checkpoints store the state.** The running counts and Kafka offsets live in the checkpoint directory. Changing the query's shape (for example, adding a grouping column) means deleting the checkpoint.
- **Expensive objects should be created once per worker, not per task.** Referencing a global spaCy model in a UDF makes Spark pickle the whole model with every task. Loading it lazily inside a module shipped to the workers (`addPyFile` + `lru_cache`) fixes this.
- **`PYSPARK_PYTHON` must point at the venv.** Otherwise the Python workers start whichever `python3` is first on PATH. Here that was Anaconda's, which failed with a numpy binary mismatch even though the driver worked fine.
- **Arrow UDFs and the Java version.** A pandas (Arrow) UDF was the first choice for batching spaCy calls, but Arrow in Spark 3.5 fails on Java 18+ (`sun.misc.Unsafe ... not available`). A plain Python UDF with a cached model was the portable compromise.
- **The default `spark.sql.shuffle.partitions = 200` is for clusters.** On a laptop it creates 200 tiny tasks per micro-batch; 4 was much faster.

**Elastic stack**
- **Upserts vs. appends:** because Spark emits the *latest* count, Logstash must update a deterministic document id instead of appending. Otherwise Kibana would add up stale counts.
- **Explicit mappings:** dynamic mapping turns strings into `text` + `keyword` subfields. An index template that maps entity fields as `keyword` keeps aggregations simple.
- **Kibana saved objects are versioned.** Importing a dashboard without `typeMigrationVersion` makes Kibana run every migration since 7.x on it, and the import fails.
- **Security trade-off:** turning off X-Pack security made local development easy but is unsafe beyond `localhost`. The configs bind to `127.0.0.1` for that reason.

**NLP**
- **Small models make mistakes on social media text.** `en_core_web_sm` tags *AI* as a place and *devs* as a person, and is confused by slang, sarcasm and lowercase names. Normalization (stripping "the", possessives and punctuation) removed many duplicates. A transformer model (`en_core_web_trf`) or a custom entity ruler would improve accuracy, at the cost of throughput.

**Engineering**
- **Secrets never go in code.** The first version had API keys in source. Moving them to `.env` and ignoring that file in git is the minimum. A key that was ever pushed should be considered leaked and rotated.
- **Infrastructure as code:** generating the Kibana dashboard from a script means it's reproducible and versioned, instead of a series of clicks.

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Missing required environment variable 'REDDIT_CLIENT_ID'` | Create `.env` from `.env.example` |
| Elasticsearch: `cluster.initial_master_nodes is not allowed when discovery.type is single-node` | You're starting ES with its own config. Use `make up`, which uses `config/elasticsearch.yml` |
| Spark: `numpy.dtype size changed` / `ModuleNotFoundError: spacy` on workers | Workers are using a different Python. The job sets `PYSPARK_PYTHON`; run it with `.venv/bin/python` |
| Nothing shows up in Kibana | Check `.logs/logstash.log`, then `curl localhost:9200/reddit-entities/_count` |
| Changed the Spark query and it fails on restart | Delete the old state: `rm -rf .checkpoints` |

## Future work

- Windowed counts (`window(created_utc, "10 minutes")` + watermark) for **trending** entities instead of all-time totals
- Sentiment per entity (e.g. VADER or a transformer) to show *how* people talk about each entity
- `docker-compose.yml` for one-command setup
- Better NER: `en_core_web_trf`, or an `EntityRuler` for tech/product names

## References

- [Kafka quickstart](https://kafka.apache.org/quickstart)
- [Spark Structured Streaming + Kafka integration](https://spark.apache.org/docs/3.5.5/structured-streaming-kafka-integration.html)
- [PRAW docs](https://praw.readthedocs.io/en/stable/)
- [spaCy named entities](https://spacy.io/usage/linguistic-features#named-entities)
- [Install Elasticsearch](https://www.elastic.co/docs/deploy-manage/deploy/self-managed/install-elasticsearch-from-archive-on-linux-macos) · [Logstash](https://www.elastic.co/docs/reference/logstash/installing-logstash) · [Kibana](https://www.elastic.co/docs/deploy-manage/deploy/self-managed/install-kibana)
- [Logstash Kafka input](https://www.elastic.co/docs/reference/logstash/plugins/plugins-inputs-kafka) · [Elasticsearch output](https://www.elastic.co/docs/reference/logstash/plugins/plugins-outputs-elasticsearch)
