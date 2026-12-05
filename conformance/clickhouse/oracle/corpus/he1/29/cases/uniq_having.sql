SELECT toStartOfMonth(day) AS m, uniqExact(profile) FROM t29 GROUP BY m HAVING count() > 10 ORDER BY m
