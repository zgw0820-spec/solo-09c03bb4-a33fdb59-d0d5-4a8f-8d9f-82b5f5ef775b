"""h2 manifest-prefetch + weighted-round HTTP/2 download API.

Modules:

* ``manifest``        - catalog, 103 Link parsing, manifest scenarios,
                         configurable prefetch staging cap (pure logic);
* ``scheduler``       - per-connection weighted round DATA-budget scheduler;
* ``server``          - h2c asyncio server: /manifest (103 + final JSON),
                         /artifact candidates and round scheduling;
* ``prefetch_client`` - demo client: same-connection prefetch, staging cap
                         backpressure, hit/switch/staged-full/fail scenarios;
* ``demo_client``     - earlier weighted-priority / pause-resume demo client;
* ``healthcheck``      - h2c /healthz probe for Docker healthchecks.
"""

__all__ = ["manifest", "scheduler", "server", "config", "prefetch_client"]
