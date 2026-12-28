# Changelog

## v0.1.0 — 2026-12-28

The first version.

- `Node`, `State`, `Stream`, `Publisher`, `Client` and `Handle`: what a program
  declares, over whatever transport it is given.
- `Mux`: several transports as one.
- Package `driver`: what a transport implements.
- Package `memory`: a transport within the process, for tests.
- Package `drivertest`: checks that a driver keeps its side.
