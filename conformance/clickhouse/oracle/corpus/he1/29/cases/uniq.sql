SELECT project, uniq(profile), uniq(n), uniq(i), uniq(f), uniq(day), uniq(at), uniq(u) FROM t29 GROUP BY project ORDER BY project
