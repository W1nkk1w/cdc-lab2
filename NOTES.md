# Lab 2 — Logical Clocks

**Team** — Kozhanazar Dastan (solo)

## Running the image

From the root of the fork, check out the commit whose `publish` job passed.
Run these commands in Bash to start all three nodes.

```bash
export IMAGE=ghcr.io/dastan2006/cdc-lab2:$(git rev-parse HEAD)
docker compose pull
docker compose up -d
curl http://127.0.0.1:8001/health
docker compose down
```

## Design decision

Each peer has its own FIFO queue and background sender. If C is offline, A can
still answer a client and send to B. After a lost acknowledgement, A retries the
same packet number. B acknowledges the retry without counting the event twice.
Transfers and snapshot markers share the queue so a marker cannot overtake money
already sent on that channel.

## A bug and its fix

With the A–C link down, `test_causal_order` found `["answer"]` in C's log.
B had seen the question, but C had only received B's reply. A vector clock counts
receives as well as sends, so C needed separate counts of visible messages per
author. [The fix](https://github.com/Dastan2006/cdc-lab2/commit/a2616d2555ebf9d5622d2c54a350c90c18bbab63)
buffers the reply until all its dependencies are visible. C then displays the
question first and advances its clocks once per delivered message.

To repeat one chaos run, use `SEED=123 ./test.sh -k part5`.
