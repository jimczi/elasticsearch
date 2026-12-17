# Trying GRAPH and MATCH on Security data

A prototype, behind a feature flag that is on in snapshot builds. It reads the entity store, the events and the alerts as
they are today: only the queries change, not the data.

```
./gradlew run -Dtests.heap.size=4G     # one node on 9200, elastic-admin / elastic-password
```

## What changes from the graph in Kibana

| In Kibana today | With `MATCH` |
|---|---|
| A `FORK` branch per relationship field, 8 per query | One edge over all the fields |
| A new request to go one step further | `HOPS(1, 3)`, in one request |
| Entity fields come from separate queries, 1,000 ids at a time | They are columns of the same row |
| Conditions on an entity apply to what one step returned | They apply at the end of the route, several steps away |

## The entity store as a graph

It is declared once, over the index that is already there:

```
PUT _query/view/entities
{"query": """
  GRAPH
    NODE entity (FROM entities-latest-default) KEY entity.id
    EDGE related (FROM entities-latest-default) ON entity.id ->
      entity.relationships.accesses_frequently.ids, entity.relationships.accesses_infrequently.ids,
      entity.relationships.administers.ids, entity.relationships.communicates_with.ids,
      entity.relationships.depends_on.ids, entity.relationships.owns.ids,
      entity.relationships.owns_inferred.ids, entity.relationships.supervises.ids,
      entity.relationships.resolution.resolved_to
"""}
```

The one-step graph around an entity, as in Kibana. `r._target` is the field the link comes from, so the relationship:

```esql
FROM entities
| MATCH FROM entity AS a WHERE a == "user:john.doe"
    VIA BOTH related AS r
    TO entity AS b
| KEEP b, r._target, b.entity.type, b.asset.criticality
```

If this user is compromised, which critical assets are within reach, and how?

```esql
FROM entities
| MATCH SHORTEST FROM entity AS a WHERE a == "user:john.doe"
    VIA related HOPS(1, 4)
    TO entity AS b
| WHERE b.asset.criticality == "extreme_impact"
| KEEP b, _hops, _path
```

The links to draw, one row each, two steps around the entity:

```esql
FROM entities
| MATCH SHORTEST FROM entity AS a WHERE a == "user:john.doe"
    VIA BOTH related HOPS(1, 2)
    TO entity
    WITH {"output": "edges"}
```

## Events and alerts as links

Use the fields the events already have as keys. Each hop then only reads the events of the entities it goes through:

```esql
SET unmapped_fields="nullify";
GRAPH
  NODE user (FROM entities-latest-default | WHERE entity.type == "user") KEY user.name
  NODE host (FROM entities-latest-default | WHERE entity.type == "host") KEY host.id
  EDGE acted_on user -> host (FROM logs-*,.alerts-security.alerts-default)
    ON user.name -> host.target.id TIME @timestamp
| MATCH FROM user AS u WHERE u == "john.doe"
    VIA acted_on AS e WHERE e.@timestamp >= NOW() - 1 day
    TO host AS h
| STATS events = COUNT(*), actions = VALUES(e.event.action) BY h, h.asset.criticality
```

For routes that mix users, hosts and services, compute one id for all of them, as Kibana does. Simplified here:

```esql
SET unmapped_fields="nullify";
GRAPH
  NODE entity (FROM entities-latest-default) KEY entity.id
  EDGE did (FROM logs-*,.alerts-security.alerts-default
            | EVAL actor = COALESCE(CONCAT("user:", user.name), CONCAT("host:", host.id)),
                   on_host = CONCAT("host:", host.target.id), on_user = CONCAT("user:", user.target.name))
    ON actor -> on_host, on_user TIME @timestamp
| MATCH SHORTEST FROM entity AS a WHERE a == "user:john.doe"
    VIA did AS d HOPS(1, 3) WHERE @timestamp >= NOW() - 1 day
    TO entity AS b
| KEEP b, _hops, _path, d.event.action
```

This one is slower for now: Lucene can't look up a computed id, so each hop reads every event in the time range.

## Good to know

- **Put the time range in the `VIA`.** Other filters can also go in a `WHERE` after the `MATCH`. The request's `filter`
  applies to every source, the entity store included.
- **Only entities in the entity store come back.** To get the others too, leave out the `NODE` and write the types on the
  edge: `EDGE acted_on user -> host (…) ON …`.
- **A 403 on the alerts alias** means the user can't read the indices behind it, which a walk needs. That is the case of
  the built-in `viewer` role.
- **One step with `HOPS` per `MATCH`**, of at most 5 hops.
- `FROM entities | DESCRIBE` lists what a graph holds, and `graph-match.csv-spec` has many more examples: starting from
  the rows of another query, several link types, a walk per time bucket.

## Comparing timings

- Run `./gradlew localDistro` and start `build/distribution/local/elasticsearch-*/bin/elasticsearch`. `gradlew run` has
  assertions on, which makes everything slower.
- Compare the whole Kibana request, with its entity queries, and one request per step for a walk of several.
- Check `_truncated` first. A walk stops at 10,000 nodes per hop, 100,000 nodes in total and 100,000 links read per hop.
  Raise it with `WITH {"max_frontier": 1000000, "max_nodes": 1000000, "max_rows": 5000000}`.
- `"profile": true` shows the queries of each hop.
