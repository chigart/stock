# Kafka partitions and consumer groups

The market topics are created with three partitions. Use `market.trades` for
these local experiments. Start the stack and initialize topics first:

```bash
make up
python -m stock_market_platform topics init
docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic market.trades
```

The topic description shows partitions `0`, `1`, and `2`. Publish trades for
several symbols; the producer uses the uppercase instrument symbol as the
Kafka message key:

```bash
python -m stock_market_platform produce \
  --type trade \
  --count 30 \
  --rate 5 \
  --seed 42 \
  --symbols AAPL,MSFT,NVDA,GOOG,AMZN,META
```

The producer's delivery logs include the topic and selected partition. A given
symbol maps consistently to one partition while the topic's partition count
and key partitioning strategy remain unchanged.

## One consumer

Run this in a terminal and stop it with Ctrl-C after observing its assignment
and received events:

```bash
python -m stock_market_platform consume \
  --topics market.trades \
  --group-id phase8-single
```

The consumer logs its group ID when joining, its assigned topic partitions,
and each successfully processed event's topic, partition, offset, key, and
event ID. Ctrl-C closes the consumer and leaves the group cleanly.

## Two consumers in one group

Start the following command in each of two terminals, using the same group ID:

```bash
python -m stock_market_platform consume \
  --topics market.trades \
  --group-id phase8-pair
```

Publish another batch of trades, then inspect the group from a third terminal:

```bash
python -m stock_market_platform produce \
  --type trade \
  --count 30 \
  --rate 5 \
  --symbols AAPL,MSFT,NVDA,GOOG,AMZN,META
docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group phase8-pair
```

The two processes have distinct member IDs but share one group and its offsets.
With three partitions and the default range assignor, one member owns two
partitions and the other owns one. Each partition is assigned to at most one
active member in this group. Stop one process with Ctrl-C and observe the
remaining member take the released partitions. Start the stopped process again
to trigger another rebalance; the assignment callback logs revocations and
new assignments.

## More consumers than partitions

Start four terminals with this same command and group ID:

```bash
python -m stock_market_platform consume \
  --topics market.trades \
  --group-id phase8-four
```

Publish events and inspect membership:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group phase8-four
```

Only three consumers can own partitions because the topic has three
partitions. At least one joined member therefore has no assignment and
processes no records until an assignment becomes available. This is expected:
adding consumers beyond the partition count does not increase parallelism for
this topic.

## Independent groups

Start two consumers with different group IDs, for example `phase8-left` and
`phase8-right`. Publish a fresh batch while both are running, then inspect each
group:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group phase8-left
docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group phase8-right
```

Both groups independently receive the same records, and each maintains its own
committed offsets. Advancing one group's offsets does not advance the other
group's offsets. New groups use the application's `earliest` reset policy, so
they may also read older retained records before the fresh batch.

## Concepts and observations

- A **partition** is an ordered, append-only log segment of a topic. Kafka
  guarantees ordering within a partition, not across the whole topic.
- The **message key** is used by the producer's partitioner to route related
  events consistently. Here the key is the uppercase instrument symbol.
- A **consumer group** is a set of consumers cooperating to process a topic.
  Separate groups each receive their own view of the records and track offsets
  independently.
- **Partition assignment** gives each partition to no more than one active
  member of a group at a time. Consumers in different groups can each read the
  same partition.
- **Consumer parallelism** for one topic in one group is bounded by the
  partition count. With three partitions, a fourth member waits without an
  assignment.
- **Rebalancing** occurs when group membership changes. Kafka revokes and
  redistributes assignments; consumers should tolerate pauses while the group
  converges.

Observed with the local single-broker stack: `market.trades` has three
partitions; one consumer receives all three, two consumers divide them
two-to-one, and four consumers leave at least one member unassigned. Restarting
a member produces revoke/assignment log entries. These are local development
observations, not production capacity or availability guarantees.
