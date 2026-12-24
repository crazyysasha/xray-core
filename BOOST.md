# Small packets sent again

This is [Xray-core](https://github.com/XTLS/Xray-core) with one addition, used in the
app [CPN](https://getcpn.app): on a bad line, small UDP packets (games, calls) go
through Hysteria2 more than once, so a lost one doesn't have to be waited for.
Everything else is Xray-core as its authors released it, with its whole history.
This is not their release: please don't bring them questions about it.

The changed files are marked `CrazyCorp VPN patch`; `git diff v26.12.22` shows all of
them. They are under the Mozilla Public License 2.0, like Xray-core (`LICENSE`).

## Settings

In the `settings` of a client's `hysteria` outbound. Without `boost`, nothing is repeated.

```json
"boost": {"min": 1, "max": 4, "at": [5, 15, 20], "size": 600, "skip": [443, 53], "gaps": [20, 60, 100]}
```

- `min`, `max`: how many times a packet is sent, 1 to 4. Between them the losses decide;
  the same number twice is always that many.
- `at`: per cent lost from which it is 2, 3 and 4 times.
- `size`: the largest packet repeated, in bytes, up to 1000.
- `skip`: ports never repeated.
- `gaps`: milliseconds from the packet to its copies. Losses come in runs, and a copy sent
  at once is lost with the packet.

What is left out takes the values above. The client tells the server, which repeats the
same way back.

## How it works

- A server repeats only for users that `hysteria.MayBoost` allows. Unset, as it is
  here, it repeats for nobody: set it from the code that knows your users.
- Losses are QUIC's own count from the acknowledgements, each side its own direction.
- Copies that make the losses worse, as on a network that caps the data, are taken back.
- A copy is a datagram that Xray-core without this change drops (checked with 26.11.9 and
  26.12.22), so either side can be older.
- `cpn` in the metrics (`/debug/vars`) holds the delay and losses of the connection.

## A new Xray-core

```sh
git remote add upstream https://github.com/XTLS/Xray-core.git
git fetch upstream --tags
git merge vX.Y.Z
go vet ./proxy/hysteria ./transport/internet/hysteria/... ./transport/internet/raw
go test ./proxy/hysteria/... ./transport/internet/hysteria/... ./infra/conf/...
```

The workflows and Dependabot's settings of the official repository are removed here: keep
them removed in the merge (`git rm`).

Then make a branch `release/X.Y.Z-boost.N`: builds are taken from it, and it stays as it is.
