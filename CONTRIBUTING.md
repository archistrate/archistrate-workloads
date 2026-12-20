# Contributing

Thanks for your interest. Issues and pull requests are welcome. For security problems, follow
[SECURITY.md](SECURITY.md) instead of opening an issue.

## Developer Certificate of Origin

Contributions are accepted under the [Apache License 2.0](LICENSE), the same license as the project (inbound =
outbound). Every commit must be signed off under the [Developer Certificate of Origin](https://developercertificate.org/):

```text
Signed-off-by: Your Name <your.email@example.com>
```

`git commit -s` adds the line. By signing off you certify that you wrote the change, or otherwise have the right to
submit it under the project's license.

## How to contribute

* Read [AGENTS.md](AGENTS.md) for the layout and conventions, and [docs/adr/](docs/adr/) for the decisions behind them.
* Run `scripts/lint.sh` and `scripts/render.sh kind dev prod` before you open a PR.
* Keep pull requests focused. CI (`ci-ok`) must pass before review.
