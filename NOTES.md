# Notes

Team: Zerek Abdikassym, Amir Abil (IT-2403)

**How to run my image:** set `IMAGE` and start the three nodes with the given compose file; they listen on ports 8001, 8002 and 8003.

```bash
IMAGE=ghcr.io/TODO-GITHUB-NAME/cdc-lab2:TODO-COMMIT-SHA docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8003/log
```

**One design decision and why:** all traffic between two nodes (chat, store, money, snapshot markers) goes through one
numbered FIFO queue per peer. An item leaves the queue only after the peer confirms it, so a partition loses nothing. The peer
skips numbers it already has, so a retry doubles nothing. The order is also what the Chandy-Lamport snapshot needs: a marker
cannot overtake money that was sent before it. The price is that one stuck request delays everything behind it for that peer,
and the queue grows in memory while the peer is cut off.

**One bug I had, how I found it, and a link to the commit that fixed it:** TODO
