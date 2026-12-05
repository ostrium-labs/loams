SELECT project, uniqExact(profile), uniqExact(n), uniqExact(project, profile), count(DISTINCT profile), countDistinct(n) FROM t29 GROUP BY project ORDER BY project
