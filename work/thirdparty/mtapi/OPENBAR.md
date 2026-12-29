# Local adaptation of github.com/voorz/mtapi

Source version v0.0.0-20261110095339-5fa9cb411aad, MIT (see LICENSE).
OpenBar uses separate pinned sessions for quotes and manual trades.
Local changes expose broker timestamps, symbol metadata, cached symbols,
connection state and bounded history. Quote callbacks retain raw deltas
while the execution cache merges one-sided updates. Automatic requote
retries are disabled. Keep these changes when updating the dependency.
