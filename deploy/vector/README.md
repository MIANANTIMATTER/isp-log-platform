# Vector config: evaluated, not used

`vector.yaml` is **not part of the deployed forward path**. ADR 0020 measured it and chose
`isp-forward` instead, because Vector's Kafka output reached 491 to 746 MB/min on the test machine
and the requirement is 2,000 to 4,000 MB/min.

The file stays so that the comparison in ADR 0020 can be repeated with
`scripts/bench/forward/forward_options.py`. Do not install it.
