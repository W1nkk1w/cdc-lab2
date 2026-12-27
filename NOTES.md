# Lab 2 — Logical Clocks

**Team** — Kozhanazar Dastan (solo)

## Running the image

From the root of my fork, use the full SHA of the commit whose `publish` job passed.

## Design decision

Each peer has a separate FIFO queue and a background sender. If node C is offline,
node A can still answer a client and send to B. When an acknowledgement is lost,
A retries the same packet number. B acknowledges the retry without counting the
event twice.

## A bug and its fix

With the A–C link down, `test_causal_order` found `["answer"]` in C's log.
B had read A's question, but C had only received B's reply. A vector clock counts
receives as well as sends, so it could not tell C which messages were missing.
The fix was to send a separate count of visible messages per author. C buffers
the reply and advances its clocks only when it can display it after the question.

To repeat one chaos run, use `SEED=123 ./test.sh -k part5`.
