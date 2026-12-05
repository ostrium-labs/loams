-- HE1 Task 29: uniq*, quantile* and aggregate states. t29: values of every
-- type the gate applications aggregate, with NULLs; t29_amt: an
-- AggregatingMergeTree table of the gate applications' states (OpenPanel's
-- countState, uniqState, sumState, minState, maxState; Langfuse's
-- argMaxState; SigNoz's quantilesState; Umami's argMinState and
-- groupArrayState; Langfuse's sumMap, maxMap and groupUniqArrayArray states,
-- D1800 as amended 2026-12-05), written in three inserts. Its cases read it
-- with -Merge, whose answers do not depend on whether the baseline has
-- merged the parts. t29_lf: Langfuse's events with usage_details,
-- cost_details, metadata and tags.
DROP TABLE IF EXISTS t29;
CREATE TABLE t29 (
    id UInt32,
    project String,
    profile String,
    n Nullable(UInt32),
    f Float64,
    f32 Float32,
    i Int64,
    d Decimal(18, 4),
    day Date,
    at DateTime('UTC'),
    at3 DateTime64(3, 'UTC'),
    u UUID,
    usage_details Map(String, UInt64),
    cost_details Map(String, Decimal(18, 12)),
    metadata Map(String, String),
    tags Array(String)
) ENGINE = MergeTree ORDER BY id;
INSERT INTO t29
SELECT
    toUInt32(number) AS id,
    ['web', 'app', 'api'][1 + number % 3] AS project,
    concat('p', toString(cityHash64(number, 1) % 400)) AS profile,
    if(number % 7 = 0, NULL, toUInt32(cityHash64(number, 2) % 1000)) AS n,
    toFloat64(cityHash64(number, 3) % 100000) / 100 AS f,
    toFloat32(number % 97) / 4 AS f32,
    toInt64(cityHash64(number, 4) % 20001) - 10000 AS i,
    toDecimal64(cityHash64(number, 5) % 1000000, 4) AS d,
    toDate('2026-01-01') + toIntervalDay(number % 120) AS day,
    toDateTime('2026-01-01 00:00:00', 'UTC') + toIntervalSecond(cityHash64(number, 6) % 10000000) AS at,
    toDateTime64('2026-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(cityHash64(number, 7) % 100000000) AS at3,
    if(number % 5 = 0, toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), toUUID('00000000-0000-0000-0000-000000000001')) AS u,
    if(number % 4 = 0, map('input', toUInt64(number % 500), 'output', toUInt64(cityHash64(number, 8) % 2000), 'total', toUInt64(number % 500 + cityHash64(number, 8) % 2000)), map('input', toUInt64(number % 300), concat('input_', ['cached', 'audio', 'image'][1 + number % 3]), toUInt64(number % 17), 'output', toUInt64(number % 900))) AS usage_details,
    map('input', toDecimal64(number % 1000, 12) / 1000000, 'output', toDecimal64(cityHash64(number, 9) % 1000, 12) / 250000) AS cost_details,
    if(number % 6 = 0, map(), map('environment', ['production', 'staging', 'dev'][1 + number % 3], concat('key', toString(number % 11)), concat('{"v":', toString(cityHash64(number, 10) % 97), '}'))) AS metadata,
    arraySlice([concat('tag-', toString(number % 23)), concat('tag-', toString(cityHash64(number, 11) % 41)), ['prod', 'beta', '', 'eval'][1 + number % 4]], 1, number % 4) AS tags
FROM numbers(3000);
DROP TABLE IF EXISTS t29_amt;
CREATE TABLE t29_amt (
    project String,
    c AggregateFunction(count),
    profiles AggregateFunction(uniq, String),
    duration AggregateFunction(sum, UInt64),
    first_at AggregateFunction(min, DateTime('UTC')),
    last_at AggregateFunction(max, DateTime('UTC')),
    last_name AggregateFunction(argMax, String, DateTime64(3, 'UTC')),
    first_name AggregateFunction(argMin, String, DateTime('UTC')),
    q AggregateFunction(quantiles(0.5, 0.9, 0.99), Float64),
    ids AggregateFunction(groupArray, UInt32),
    usage AggregateFunction(sumMap, Map(String, UInt64)),
    cost AggregateFunction(sumMap, Map(String, Decimal(18, 12))),
    meta AggregateFunction(maxMap, Map(String, String)),
    tags AggregateFunction(groupUniqArrayArray, Array(String))
) ENGINE = AggregatingMergeTree ORDER BY project;
INSERT INTO t29_amt SELECT project, countState(), uniqState(profile), sumState(toUInt64(id)), minState(at), maxState(at), argMaxState(concat('n', toString(id)), at3), argMinState(concat('m', toString(id)), at), quantilesState(0.5, 0.9, 0.99)(f), groupArrayState(id), sumMapState(usage_details), sumMapState(cost_details), maxMapState(metadata), groupUniqArrayArrayState(tags) FROM t29 WHERE id < 1000 GROUP BY project;
INSERT INTO t29_amt SELECT project, countState(), uniqState(profile), sumState(toUInt64(id)), minState(at), maxState(at), argMaxState(concat('n', toString(id)), at3), argMinState(concat('m', toString(id)), at), quantilesState(0.5, 0.9, 0.99)(f), groupArrayState(id), sumMapState(usage_details), sumMapState(cost_details), maxMapState(metadata), groupUniqArrayArrayState(tags) FROM t29 WHERE id >= 1000 AND id < 2000 GROUP BY project;
INSERT INTO t29_amt SELECT project, countState(), uniqState(profile), sumState(toUInt64(id)), minState(at), maxState(at), argMaxState(concat('n', toString(id)), at3), argMinState(concat('m', toString(id)), at), quantilesState(0.5, 0.9, 0.99)(f), groupArrayState(id), sumMapState(usage_details), sumMapState(cost_details), maxMapState(metadata), groupUniqArrayArrayState(tags) FROM t29 WHERE id >= 2000 GROUP BY project;
