# Kafka offsets and delivery semantics

These experiments use the local `market.trades` topic. Start Kafka and
initialize the market topics before running them:

```bash
make up
python -m stock_market_platform topics init
```

The topic persists across normal shutdowns and may already contain older
records. The recovery experiment sets its new group's starting offsets to the
current log end before producing its test batch. Use a fresh group ID for each
run so existing offsets do not change the result.

## Inspect offsets and consumer lag

Inspect a group after it has consumed records:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group phase9-recovery-demo
```

The output includes the group ID, topic, partition, `CURRENT-OFFSET`,
`LOG-END-OFFSET`, and `LAG`. A committed offset is the **next** record the
group will read, not the offset of its last processed record. The log-end
offset is also the next offset to be written. For a partition with a committed
offset, lag is `LOG-END-OFFSET - CURRENT-OFFSET`; a lag of zero means the group
has caught up to the log end at the time of inspection. An absent committed
offset is different from offset zero and means the group has not established a
position for that partition yet.

## Recover after committing part of a batch

Use a unique group ID, first positioning it at the current end of the topic.
The offset reset command is non-destructive to topic records:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --reset-offsets \
  --group phase9-recovery-demo \
  --topic market.trades \
  --to-latest \
  --execute

python -m stock_market_platform produce \
  --type trade \
  --count 6 \
  --rate 1000 \
  --seed 9025 \
  --symbols AAPL,MSFT,NVDA

python -m stock_market_platform consume \
  --topics market.trades \
  --group-id phase9-recovery-demo \
  --max-messages 3

docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group phase9-recovery-demo

python -m stock_market_platform consume \
  --topics market.trades \
  --group-id phase9-recovery-demo \
  --max-messages 3
```

The first bounded run processes and commits three records, then exits. The
remaining records stay available. Restarting with the same group ID resumes
from each partition's committed offset; records whose offsets were committed
are not normally delivered again. Inspect the group again to confirm its lag
has fallen.

`--max-messages` limits the total number handled by this consumer process; it
does not guarantee an equal number from each partition. Use the consumer logs
and per-partition offset table to interpret the result.

## Replay with an independent group

Run a new group against the same topic:

```bash
python -m stock_market_platform consume \
  --topics market.trades \
  --group-id phase9-replay-demo \
  --max-messages 3

docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group phase9-replay-demo

docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group phase9-recovery-demo
```

The application configures `auto.offset.reset=earliest`, so a new group starts
at the earliest retained records, not necessarily at the start of the most
recent six-record batch. It can replay records without changing the existing
recovery group's offsets. Use a new replay group ID for every independent
replay.

## Demonstrate duplicate delivery

Produce one new record, then run the consumer's controlled failure option:

```bash
python -m stock_market_platform produce \
  --type trade \
  --count 1 \
  --rate 1000 \
  --seed 9026 \
  --symbols AAPL

python -m stock_market_platform consume \
  --topics market.trades \
  --group-id phase9-recovery-demo \
  --simulate-crash-before-commit
```

The command processes and logs one record, then exits with status 1 before
storing or committing its offset. This controlled failure reproduces the
processing/commit failure window without forcibly killing the local process.
Inspect the offsets to verify the committed offset is unchanged and lag is
nonzero, then restart without the option:

```bash
python -m stock_market_platform consume \
  --topics market.trades \
  --group-id phase9-recovery-demo \
  --max-messages 1
```

The same record (same topic, partition, offset, and event ID) is processed
again. The application cannot atomically commit an arbitrary downstream side
effect and Kafka's offset in this flow. If processing succeeds but the offset
commit does not, Kafka correctly makes the record available again. Downstream
processing should therefore be idempotent, for example by using a stable event
ID as a deduplication key.

## Delivery semantics in this application

- **Consumer offset:** the position of a group in a partition. Kafka stores
  committed offsets per group and partition. Each partition is independently
  ordered and tracked.
- **Committed offset:** the next record to consume. A higher committed offset
  does not prove that an external side effect was atomically committed with
  it.
- **Automatic commits:** Kafka clients can periodically commit offsets without
  application coordination. This consumer disables `enable.auto.commit` and
  `enable.auto.offset.store`, avoiding commits that race ahead of processing.
- **Manual offset management:** after processing succeeds, this consumer
  stores `message.offset + 1` and synchronously commits it. Processing or
  commit failures stop the consumer and are surfaced as errors.
- **At-most-once:** committing before processing avoids replay after a crash,
  but can lose a record if the process fails after commit and before the
  processing side effect.
- **At-least-once:** processing before committing avoids advancing past a
  failed record, but a crash or commit failure between those steps can cause
  duplicate delivery. This is the behavior demonstrated above.
- **Exactly-once:** this application does not implement exactly-once
  processing. Kafka offsets are not committed in a transaction with arbitrary
  downstream storage or side effects. No exactly-once guarantee is claimed.

## Observed local results

On the local single-broker stack, `phase9-recovery-demo` was positioned at
partition offsets `0:81`, `1:160`, and `2:22`. After publishing six trades,
processing three advanced partition 0 to offset 83 and partition 1 to 161;
partition 1 had lag 3. Restarting with the same group consumed offsets 161–163
on partition 1, reducing its lag to zero.

After one more trade was published to partition 0 at offset 83, the simulated
pre-commit termination left that partition's committed offset at 83 with log
end 84 and lag 1. Restarting the same group processed offset 83 again. A new
`phase9-replay-demo` group began at retained partition-2 offset 0; after
processing three records its offset was 3, while the recovery group's offsets
remained unchanged. These are observations from this local run, not guarantees
about other topic contents or deployment configurations.
